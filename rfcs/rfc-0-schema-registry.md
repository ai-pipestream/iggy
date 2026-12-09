- Feature Name: `schema_registry`
- Start Date: 2026-11-18
- RFC PR: [apache/iggy#5261](https://github.com/apache/iggy/pull/5261)
- Discussion: [apache/iggy#0000](https://github.com/apache/iggy/discussions/0000)
- Iggy Issue: [apache/iggy#0000](https://github.com/apache/iggy/issues/0000)

## Summary

This proposal adds a schema registry to the Iggy server. Producers register Protobuf and Avro schemas under a subject,
and the registry checks each new version against that subject's compatibility rule. A message carries its schema id in
the message header and not in its payload. The eight bytes Iggy reserved in the header hold the id, the payload format
and, for Protobuf, the message indexes. Consumers use the id to retrieve the writer schema. Existing serializers can use
a defined Confluent-compatible subject and version API on Iggy's HTTP listener, and the Kafka gateway moves the id and
the message indexes between their payload prefix and the header. A topic owner can bind a topic to a subject so Iggy
checks the schema ids in each batch before appending it. Work on JSON Schema and Thrift begins immediately after
Protobuf and Avro pass the compatibility tests.

## Motivation

Kafka applications using registries such as Redpanda and Apicurio can keep the serializers they use with Confluent
Schema Registry. The shared conventions let teams serialize and read each other's events consistently. Iggy proposes to
support the same [registry API][registry-api], and the same [schema id wire format][wire-format] for Kafka clients that
connect through the Kafka gateway. Inside Iggy the id is stored in the reserved bytes of the message header and not in
the payload.

A Java producer that registers `orders-value` could use Iggy's registry and Kafka gateway. A team that moves its
producers to an Iggy SDK first could leave its consumers on the gateway, which adds the prefix their deserializers
expect. To replay existing records, the operator first imports the writer schemas and their dependencies, preserving the
original ids and pinned versions.

Replay makes registry durability part of the broker's data contract. A team replaying a year of orders needs the writer
schema for every retained id, not just the latest schema for the topic. A second team sharing `Money` between order and
invoice Protobuf messages needs to register that definition once and pin the version used by each parent schema. An
external registry can provide both capabilities, but its backup, permissions, availability, and deletion policy then
have to be coordinated separately with Iggy's retained messages.

Running Apicurio Registry 3 in Kafka-backed mode requires a compacted topic, which Iggy's gateway does not provide. An
embedded registry also lets Iggy check schema ids locally before appending a batch.

This RFC assumes familiarity with Iggy, producers, consumers, and topics. Readers new to schema registries can start
with the [IBM overview][ibm], [Conduktor guide][conduktor], or [Confluent course][course].

[registry-api]: https://docs.confluent.io/platform/current/schema-registry/develop/api.html
[wire-format]: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format
[ibm]: https://www.ibm.com/think/topics/schema-registry
[conduktor]: https://www.conduktor.io/glossary/schema-registry-and-schema-management
[course]: https://developer.confluent.io/courses/schema-registry/manage-schemas/
[discussion-2554]: https://github.com/apache/iggy/discussions/2554

## Guide-level explanation

### How a message finds its schema

```mermaid
sequenceDiagram
    participant P as Producer
    participant R as Registry
    participant T as Topic
    participant C as Consumer
    P->>R: Register schema under a subject
    R->>R: Check compatibility
    R-->>P: Schema id
    P->>T: Id in the header + payload (every message)
    T-->>C: Id in the header + payload
    C->>R: Fetch schema by id on cache miss
    R-->>C: Schema
    C->>C: Decode payload
```

### Subjects, versions, and schema ids

A subject owns a line of schema versions. Suppose the Avro `Order` schema is the first version registered under
`orders-value` and the registry returns id 42. If the reply is lost, the producer can submit the same request again.
It gets 42 back and the subject still has one version.

When the team adds `currency` with a default, the registry accepts the new schema as version 2. If this schema is new
to the registry, it gets a new id, say 43. Yesterday's orders still carry 42. Consumers can cache both schemas by id.
Another subject that registers the same canonical schemas gets its own version history and uses the same global ids.

For Protobuf, Iggy resolves the pinned imports and compiles the schema into descriptors. It uses those descriptors
to check compatibility and assign a global id. Editing a comment or changing indentation preserves both the id and
the subject version. Changing a field option changes the schema and, if compatible, creates a new version.

A subject can opt into strict text matching. A comment edit then creates a new version with the same id. Fetching
by subject and version returns the exact submitted text. Fetching by id returns the first submitted text for that
id that the caller can read.

### The schema id in the message header

Every Iggy message header ends with eight reserved bytes, which producers send as zero today. This proposal defines them
as shown below. The split into a `format` byte, a four-byte `schema` id and three more bytes follows the sketch in
[discussion 2554][discussion-2554].

| Field | Size | Meaning |
| --- | --- | --- |
| `format` | 1 byte | The format of the payload: 1 for JSON, 2 for Avro, 3 for Protobuf and 4 for Thrift. Zero means a custom format or no format stated, which is also what existing messages carry. |
| `schema` | 4 bytes | The schema id as an unsigned little-endian integer, like the other header fields. Zero means the message has no schema id. |
| Message indexes | 3 bytes | For Protobuf, the message indexes described below. Zero for every other format. |

An Iggy producer sets `schema` to 42 and `format` to Avro, and sends the encoded Avro order as the payload with nothing
in front of it. A consumer that already knows the schema reads the same bytes as today. Messages stored before the
fields are defined have zero there and read as messages without a schema id. A topic accepts nonzero fields only after
its owner enables them with the topic option `message_schema_fields`, and an older client cannot poll such a topic.
[Wire, storage, and SDK compatibility](#wire-storage-and-sdk-compatibility) explains why.

Kafka clients keep the Confluent format, which puts the numeric schema id in front of the record value.

| Bytes | Meaning |
| --- | --- |
| 0 | Zero marks the framing version. |
| 1 to 4 | The schema id is a positive, signed 32-bit integer written big-endian. |
| 5 onward | Protobuf message indexes, when applicable, followed by the encoded message. |

On a topic bound to a subject, the Kafka gateway converts between the two forms. On produce it removes the five bytes
and the message indexes from the front of the record value and writes the id and the indexes to the header. On fetch it
puts them back in front of every message whose `schema` is not zero. A Java producer with a Confluent serializer and a
Rust consumer with an Iggy deserializer can then use the same topic, and so can a Rust producer and a Java consumer.
Clients configured to put a schema GUID in a Kafka header must select payload-prefix mode.

A Protobuf schema is a `.proto` file that can declare several message types, and one schema id covers the whole file.
The message indexes say which of those types a payload holds, which the id alone cannot say. They select a type by its
position in the descriptor. The path `[1, 0]` selects the first nested message of the second top-level message. The
length and indexes are `2, 1, 0`, which encode as the hex bytes `04 02 00` using zigzag varints. The path `[0]` has a
shorthand encoding of `00`. Reordering message declarations can change what an index selects, so Iggy preserves their
order.

The header holds the encoded indexes unchanged, followed by zeros. Three zero bytes therefore select the first message
of the file. Three bytes are enough for a top-level message up to index 8191 and for a message nested one level deep
when both indexes are at most 63. When the encoded indexes are longer than three bytes, the three header bytes are
`FF FF FF`, which is not the encoding of any path, and the encoded indexes stay in front of the message in the payload.
In every other case a Protobuf payload is exactly the encoded message. Avro has no message indexes, so an Avro payload
is always exactly the encoded record.

### Registering and reading back

The orders producer registers its first Avro schema with this request.

```text
POST /subjects/orders-value/versions
{
  "schemaType": "AVRO",
  "schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"
}
```

In this example the response is `{"id":42}`. A consumer reading an order with that id fetches its writer schema
with `GET /schemas/ids/42`, even after version 2 becomes the latest version under `orders-value`. Registering a
schema is a management operation, so a producer that can only send messages cannot register one by itself. With
auto-registration disabled, it can look up schemas already registered under the topic's subject and fetch their
pinned imports.

### Compatibility rules and errors

Each subject carries a compatibility rule. The default rule is `BACKWARD`, which means consumers using the new schema
must still read data written with the previous one. Subjects can choose another rule, and a global default covers
subjects without an override. A failed registration stores nothing.

Suppose the team adds a required Avro `currency` field without a default. Yesterday's orders have no value for it.
Under `BACKWARD`, registration returns HTTP 409 with an `error_code` and a `message` explaining the
incompatibility. The team can test the change without registering it and request details with `verbose=true`.

### Enforcement is opt-in per topic

A topic owner opts in by binding the topic to a subject. If any message in a batch has no schema id in its header,
carries an id outside that subject, or states a format that is not the schema's, Iggy rejects the whole batch.
Soft-deleted versions still count. Kafka tombstones pass. The check covers the schema id and the format and never reads
the payload. Payload validation belongs to a later phase. On a bound topic the Kafka gateway also removes and restores
the Confluent prefix as described above.

Binding a topic to an existing subject requires permission to manage both. Binding it to a new subject creates the
subject with inherited settings. The topic accepts messages with an id once that subject's first schema is registered. A
binding applies to new writes. An owner can change or remove it. Iggy acknowledges the change once it is committed and
applied on every shard of the node that answers. A bound subject and its versions are protected from permanent deletion.

## Reference-level explanation

### Integration with the existing server

- The server has no key-value store. Replicated metadata is a set of typed state machines for users and streams. One
  consensus group orders their operations, shard 0 applies them, and every shard reads the applied state through its own
  read handle.
- Every node tracks the highest metadata operation it has applied. A request can name the operation it needs, and the
  node holds the request until it has applied that operation or answers with a retryable error. The Rust SDK stamps
  each request with the highest commit it has seen.
- The HTTP listener runs on shard 0 and accepts bearer credentials as a JWT or a personal access token. Its default
  request limit is 2 MB. A follower relays a control-plane write to the metadata primary.
- The server never inspects a message payload. On produce it walks each message to verify checksums and nothing else.
- Every message header ends with eight reserved bytes. The message checksum covers them, and the server and the SDKs
  reject a message in which they are not zero. [Discussion 2554][discussion-2554] sketched a split into a one-byte
  `format`, a four-byte `schema` id and three bytes that stay reserved. Its example values for `format` were 0 for a
  custom format, 1 for JSON and 2 for Avro.
- A batch is accepted or rejected as a whole. A rejected binary request returns a status code with an empty body.
- Topic options form a closed catalog. A critical option must also appear in the resource's critical-keys marker on
  creation and update. A node that does not know a marked option refuses to serve the resource.
- The Kafka gateway is a separate process that reaches Iggy through the Rust SDK. It produces and fetches as one Iggy
  user of its own. Every gateway-written message has a `kafka.v` mapping-version header. The gateway stores a record
  value as the payload and the record key in `kafka.key`. A null or empty value becomes one zero byte with a
  `kafka.value` marker. Original Kafka headers use the `kafka.h.` prefix. A record that does not fit header limits uses
  an envelope marked by `kafka.envelope`.
- The gateway stores records in Iggy's own message format so that a Kafka consumer can read a topic an Iggy producer
  wrote. On fetch it serves a message without `kafka.v` as a record whose value is the payload.
- The `kafka.` namespace is a storage-mapping convention, not authenticated proof of origin. A native producer can
  write the same markers.
- The Rust SDK has no payload serializer abstraction. Messages take raw bytes. The SDK can encrypt the payload and the
  user headers on the client, and it does not encrypt the message header.

### The first-release protocol surface

The compatibility claim covers the following operations, and the payload-prefix wire format as Kafka clients see it
through the gateway. It does not cover the entire Confluent product API.

| Operation | Routes |
| --- | --- |
| Register or look up a schema | `POST /subjects/{subject}/versions`, `POST /subjects/{subject}` |
| Read a version or its schema text | `GET /subjects/{subject}/versions/{version}`, `GET /subjects/{subject}/versions/{version}/schema` |
| List subjects and versions | `GET /subjects`, `GET /subjects/{subject}/versions` |
| Read by global id | `GET /schemas/ids/{id}`, `GET /schemas/ids/{id}/schema`, `GET /schemas/ids/{id}/versions` |
| Inspect references | `GET /subjects/{subject}/versions/{version}/referencedby` |
| Delete | `DELETE /subjects/{subject}`, `DELETE /subjects/{subject}/versions/{version}` |
| Configure compatibility and identity | `GET`, `PUT`, and `DELETE` on `/config` and `/config/{subject}` |
| Test compatibility | `POST /compatibility/subjects/{subject}/versions/{version}`, `POST /compatibility/subjects/{subject}/versions` |
| Import and inspect mode | `GET` and `PUT` on `/mode` and `/mode/{subject}` |
| List schema types | `GET /schemas/types` |

The routes accept `application/vnd.schemaregistry.v1+json`, `application/vnd.schemaregistry+json`, and
`application/json`, and return the corresponding registry JSON shapes. `deleted=true` applies to lookups and reads,
`permanent=true` to deletion, `verbose=true` to compatibility tests, and `normalize` to registration, lookup, and
compatibility tests. The default `format` is supported. Other `format` values, schema contexts, schema tags,
`version:-1`, GUID lookup, and the extended `guid`, `ts`, and response `deleted` fields are outside this release and
return an explicit unsupported-request error where they affect a request.

Absent, null, or empty `metadata` and `ruleSet` objects are accepted. A nonempty `ruleSet`, or a nonempty
`metadata` object, returns HTTP 422 with error code 42201 because the first release cannot honor the associated
behavior. Version records still reserve both fields for a later phase.

Missing subjects, versions, and schemas return HTTP 404 with codes 40401, 40402, and 40403 respectively. Invalid
schemas return HTTP 422 with code 42201. An incompatible registration returns HTTP 409 with code 409. A compatibility
test returns `{"is_compatible":false}` for that candidate and includes a `messages` array only with `verbose=true`.

Other errors include 42203 for an invalid compatibility level, 42204 for an invalid mode, 42205 for a forbidden
import, and 42206 for a reference or dependent conflict. Iggy-specific quota exhaustion uses 42207. A full
registration queue returns HTTP 429 and is retryable. Storage, timeout, forwarding, and exhausted-id-space failures
use 50001, 50002, 50003, and 50004 respectively. Codes 42207 and 50004 are Iggy extensions to the mirrored
numbering. Every registry error body has `error_code` and `message`. Binary produce errors remain Iggy status codes
with empty bodies.

### Delete behavior

A soft delete marks a subject-version without removing its global id. Ordinary listings and latest-version reads omit
it, while `deleted=true` and global-id reads can still resolve it. The set of ids accepted on a bound topic includes
active and soft-deleted versions. Registering the same schema again under the same subject creates a new version with
the same global id, and soft-deleted versions continue to count toward the next version number.

Deleting a whole subject soft-deletes every version and removes its compatibility and normalization overrides. A later
registration inherits the global configuration unless a new override is created. Active dependents block deletion of a
referenced version with HTTP 422 and error code 42206. A soft-deleted order still needs its pinned version of `Money`
for replay. Iggy therefore proposes to allow soft deletion of that dependency but to refuse permanent deletion until
the last dependent version has been permanently removed.

Hard deletion requires a preceding soft delete and a numeric version, not `latest`. It is refused while the version
has an active or soft-deleted dependent or while any topic is bound to its subject. The latter rule is conservative
because scanning all retained messages for an id is not a registry metadata operation. Unbinding is therefore an
administrative assertion that later deletion may make old messages undecodable.

Hard deletion removes the subject-version and its submitted text. If another active or soft-deleted subject-version
uses the global id, the global record remains. Removing the last use removes the global record, and a later
registration of that schema can receive a different id. Numeric ids are never reused. Soft-deleted versions retain
their numbers, while a hard-deleted version number can be reused by a later registration, matching the existing
protocol's behavior.

### How clients reach the registry

The registry routes mount on the existing HTTP listener under the path prefix `/schema-registry`, so a client's base URL
is the listener address followed by that prefix. Every supported client is tested with such a base URL. A follower
relays a registry write to the metadata primary as it relays other control-plane writes. The registry routes have their
own request body limit, sized so that a 1 MiB schema still fits after JSON escaping and its reference list, because an
Avro schema is JSON inside a JSON string and can nearly double in size.

Iggy uses its existing bearer authentication. For clients configured for HTTP Basic, the registry also accepts an Iggy
username and that user's personal access token in the password field over HTTPS. Both forms use the token owner's
permissions. OAuth deployment support is outside this proposal.

Subject names can contain a slash. Version 8.1.1 of Confluent's Java Protobuf serializer sends subject
`common/money.proto` as `common%2Fmoney.proto` in the path, and the router must treat it as one path parameter.
With auto-registration disabled, the serializer still issues POST lookups that require read permission and cannot
create a version.

A deserializer with an empty cache requests the root schema by id with the subject in the query string. The
response includes the reference list. For each import the client can fetch the pinned subject version with
`deleted=true`, so replay can resolve a soft-deleted dependency. Iggy's own serializers and the Kafka gateway use the
same HTTP routes in the first release.

### Schema identity and canonicalization

#### Global records and version records

A global schema record contains the schema type, canonicalization version, canonical form, sorted resolved references,
numeric id, and representative submitted text. A subject-version record contains the global id, its exact submitted
text, its resolved references, its deletion state, and empty slots for `metadata` and `ruleSet`. This separation lets a
strict subject retain byte-distinct versions without multiplying global ids for schemas that have the same meaning.

The fingerprint covers the schema type, canonicalization version, canonical form, and resolved references sorted by
`name`, `subject`, and `version`. Reference order does not affect identity. Duplicate entries with the same `name` must
be identical after sorting. Two different pins for one `name` are rejected as ambiguous. Changing a pin changes the
fingerprint even when the parent text is unchanged.

Canonicalization versions are format-specific, such as `protobuf-v1` and `avro-v1`. An upgrade never recomputes a
stored fingerprint under a new algorithm. Semantic lookup canonicalizes the candidate under every supported
algorithm version and tries each corresponding fingerprint, newest first. Registration reuses an older matching
global id when one exists and uses the newest algorithm only for a genuinely new schema. Changing the canonical
form requires tests that check existing ids across the upgrade.

#### Semantic and strict matching

Semantic matching is the registry default. Strict text matching requires a subject override of `normalize=false` in
the subject configuration. A request with `normalize=true` selects semantic matching. An omitted or false request
flag uses the subject setting. A change to that setting advances the subject revision.

Strict matching adds a byte comparison when looking up a subject version. Both modes use the same canonical
identity and compatibility checks. An accepted change to an annotation creates a version in either mode.

#### Protobuf canonical form

The Protobuf handler compiles the root and its pinned imports into a graph of `FileDescriptorProto` records.
Compatibility compares the resolved descriptors under the subject's rule. Global identity uses the canonical
descriptor graph and the pins. A different fingerprint alone says nothing about whether the change is compatible.

Canonicalization removes `SourceCodeInfo` and clears the synthetic root filename. It keeps import names, sorts
dependencies, and remaps the `public_dependency` and `weak_dependency` indexes. Option fields are serialized
deterministically by field number. Repeated option values retain their order.

Message, nested-message, field, oneof, enum-value, and extension declaration order remains unchanged. In particular,
top-level and nested message order cannot be normalized away because wire message indexes depend on it. Syntax,
editions, package names, defaults, JSON names, reserved ranges, custom options, and uninterpreted options remain in the
canonical descriptor. Unknown options are not discarded merely because the registry does not understand them.

#### Avro canonical form

The Avro handler parses named types with their namespaces and emits deterministic JSON. Primitive schemas use their
simple form, names are fully qualified, redundant namespace attributes are removed, and object keys are sorted. Array
order is retained, including record fields, union branches, and enum symbols. Defaults are rendered from their parsed
JSON values rather than their source formatting.

Unlike Avro Parsing Canonical Form, this rendering retains `doc`, `default`, `aliases`, logical types, and custom
properties. Those fields affect compatibility, annotations, or later validation and cannot be stripped from identity.

#### Requirements for later formats

JSON Schema canonicalization must define dialect selection, `$id` and base-URI handling, `$anchor`, `$dynamicRef`,
unknown keywords, and deterministic JSON rendering before JSON Schema support is complete. Thrift canonicalization
must define defaults, namespaces, typedefs, includes, services, field ids, requiredness, and annotations. Neither
format is claimed to have a settled canonical form in this RFC.

### References between schemas

A schema may name other schemas as dependencies. For a separately registered dependency, the request gives its import
name, subject, and version. The registry resolves each pin against an active or soft-deleted stored version and rejects
a missing pin before writing a version. The resolved graph is immutable when dependencies gain newer versions later.

Suppose `order.proto` imports `common/money.proto` and uses `payments.Money`. The producer supplies reference name
`common/money.proto`, subject `payments-types`, and version 3. The Protobuf handler matches the import path, loads that
version, and resolves `payments.Money` through its descriptors and pinned imports. A missing version or type fails the
registration.

The import path and subject name serve different purposes. A serializer can use the filename as the dependency subject
or choose another naming strategy. A well-known type such as `google.protobuf.Timestamp` can resolve from the bundled
descriptor set when no explicit reference is supplied. An explicit reference always wins.

Two imports that lead to the same pinned file reuse one descriptor. Conflicting definitions of one fully qualified
type in a graph fail registration and identify both paths. For Avro, nested named records must resolve even when the
client lists the outer dependency first. Resolution repeats until all names resolve or no progress is possible.

### Compatibility checking

The registry parses each candidate and compares it with every active version required by the subject rule. A transitive
rule checks every earlier active version, and a plain rule checks only the latest active version. Soft-deleted versions
do not participate. A failed check leaves the subject unchanged.

One format interface covers parsing, canonicalization, fingerprinting, reference listing, and compatibility. The
registry core handles subjects, versions, ids, configuration, and permissions once.

The registry parses and compares schemas before submitting the metadata operation. These tasks yield to shard 0's
reactor at bounded work intervals, and only the final conditional store commit enters metadata replication.
Dependency count, graph bytes, descriptor nodes, and compared versions all have hard limits under the quota rules
below.

### Key-value store assumptions

The registry would use Iggy's proposed metadata key-value store. That store is separate work, tracked on its own
ticket, and the two efforts proceed at the same time. The registry therefore codes against a small generic interface,
and the requirements below are the list both sides check against as the store takes shape. A temporary, simpler
storage implementation of the same interface can support a proof of concept, serializer work and registration tests
during development. The registry does not ship until the finished Iggy store sits behind that interface, and the
registry work can stay on its development branch until then.

| Operation | What the registry needs |
| --- | --- |
| Read by key | Fetch a global schema, subject-version, configuration, or revision. |
| Scan a prefix | List subjects, versions, bindings, and reverse references in key order. |
| Conditional write | Test a bounded set of revisions and publish all registration changes atomically. |
| Commit with topic metadata | Commit a subject change and the topic binding that depends on it as one operation, so neither survives a crash without the other. |
| Durable commit | Match the failure durability of the topics whose messages carry registry ids. |
| Visibility after commit | Return no id to a client and publish none to a shard before its write is committed and durable. A committed id never rolls back, so a view change cannot hand the same id to another schema. |
| Commit position | Wait for the node to apply committed writes before reporting an unknown id. A read after the wait sees every write committed up to that position. |
| Replication and state transfer | Hold the same records on every node, and carry them with state transfer, backups and restore. |
| Version gates | Version the snapshot and wire formats so an older node refuses state it cannot read, as `MIN_READABLE_SNAPSHOT_FORMAT_VERSION` does for metadata snapshots. |
| Bounded values | Store a 1 MiB schema text, a 16 MiB write with its references and 256 MiB in total, and account for all of it in memory and checkpoints. |
| Shard access | Give the shard that runs the produce check a synchronous, allocation-free read of the ids and schema types of the bound subject's active and soft-deleted versions, with no cross-shard message. Replace that view atomically at one commit position. The check costs one lookup per distinct id in a batch. |
| Delete by key | Remove individual version and global records during hard deletion. |

#### Commit and recovery

The metadata consensus group and each partition order their operations separately. A metadata checkpoint saves a
snapshot at a committed operation. For streams, a checkpoint writes only the streams changed since the previous
checkpoint ([apache/iggy#5118](https://github.com/apache/iggy/pull/5118)) to new segment files and records every file
making up the snapshot in a root. Iggy records the operation and snapshot checksum in the superblock before reclaiming
the corresponding journal entries. Recovery restores the snapshot and replays subsequent committed operations.
Partitions checkpoint independently, including when the write-ahead log reaches a size limit or a partition has been
idle.

A producer can register a schema and append an order before the next metadata checkpoint. After a restart the order
may already be in a partition segment. The registry must recover the acknowledged id and its pinned imports even if
the registration was still in the journal. The partition offset cannot tell the registry which metadata operation
to replay.

The proposal puts registry writes in the metadata consensus group. A change to a topic's binding and the
corresponding change to the subject then commit together. If the store orders writes separately, the store owners
need to show how both changes survive a crash together. A delayed list of bindings could let Iggy permanently
delete a schema while a topic still uses it.

Where the schema bodies live inside that storage is an open choice for the store owners. Bodies can sit inside
metadata snapshots with the records that reference them, or snapshots can reference immutable bodies the store
persists separately, much as a stream checkpoint root now lists segment files holding only changed streams. The
second layout keeps snapshots smaller, but the store must then persist each body before its id becomes visible and
keep it for as long as any snapshot, journal entry, backup or state transfer can still reference it. The test plan
compares both layouts against the recovery and latency requirements.

#### Concurrent registration and deletion

The registry checks compatibility before submitting the write. It records the revision of each subject,
configuration and referenced version used in that check. A subject's revision changes with its history, settings,
bindings or the list of versions that reference it. Checking the subject revision covers earlier versions used by a
transitive comparison. If an input has changed by the time the write is applied, registration reads it again and
repeats the check.

The write checks the fingerprint lookup and id counter before publishing a new global record, subject version,
references and counter update together. An existing canonical schema reuses its id. A retry matching an active
version leaves the history unchanged.

Deletion checks the same revisions. A soft-deleted order still references its pinned version of `Money`. Permanent
deletion of that version and registration of an order referencing it cannot both succeed. Binding changes check the
current subject and topic revisions, including whether the subject already exists.

#### Id allocation and import

Ids and versions occupy the positive signed 32-bit range. The id counter never decreases or reuses a value, including
after hard deletion. A request that needs id 2^31 or a version above 2^31-1 fails before commit. Id-space exhaustion
returns error code 50004 and requires operator intervention rather than wraparound.

`READONLY` rejects writes. Subject-level `IMPORT` requires an empty or nonexistent subject. Global `IMPORT` requires an
empty registry. Import accepts an explicit positive id and version, validates the schema and references, and skips the
compatibility check so existing history can be restored. An id already assigned to a different canonical schema is
rejected with 42205. The same commit advances the id counter above the imported id when necessary. Returning the
subject or registry to `READWRITE` uses the same revision-checked write path. Bulk export and import tooling are
separate work.

#### When a node can report an unknown schema id

A producer can register over HTTP and immediately send on another connection. A consumer can also look up through a
different node or user. Iggy requests can specify `minimum_metadata_op`, the earliest metadata operation the node
must have applied. A separate connection may have no record of the registration.

If store writes share the metadata commit sequence, a miss causes the node to ask the metadata primary for its
current position, wait until it applies that position, and check again. If the store has its own sequence, it must
provide the same way to find the last committed operation and wait for the node to apply it. A timeout is
retryable. This rule applies to registry reads and to writes to bound topics.

One produce batch collects all its missing ids and waits at most once for the node to catch up before rechecking them. A
known id never waits. A node remembers each id it found unknown together with the primary position it waited for.
Another miss for that id is rejected at once until the node applies an operation past that position, so a producer that
keeps sending an unknown id costs one round trip to the primary, not one per batch.

A binding change is acknowledged once it is committed and every shard of the answering node has applied it, and the
reply carries its commit position. Another node applies it when it catches up, and until then it can check a batch
against the previous binding. A caller that needs the new binding on every node passes the returned position as
`minimum_metadata_op` on its produce requests. Waiting for every node instead would let one replica that is down block
every binding change.

#### Resource limits and shard access

The values below are starting points for measurement. They are conservative and become configurable server defaults
only after checkpoint and produce costs are measured.

| Limit | Starting point for measurement |
| --- | --- |
| Submitted schema text | 1 MiB per root schema |
| Resolved references | 256 distinct versions and 16 MiB of schema text per graph |
| Reference depth | 64 |
| Parsed descriptor or schema nodes | 1,000,000 per registration |
| Versions per subject | 1,024 |
| Subjects per registry | 10,000 |
| Versions per registry | 100,000 |
| Original plus canonical schema bytes | 256 MiB across the registry |
| Concurrent registration tasks per node | 8, with a queue of 64 |

A request above a per-request limit fails with 42201. A registry or subject quota failure uses 42207. A full
registration queue returns 429. Registration yields after each 64 KiB of input and each 64 compatibility
comparisons, so shard 0 can process other metadata operations. The limits bound work without claiming a wall-clock
deadline on every machine.

Metadata state is held in memory on every node and checkpointed. A thousand 10 KiB schemas add about ten megabytes
before indexes, while ten thousand 100 KiB schemas add about a gigabyte. The byte quota includes original and canonical
bodies so that the second case cannot arise accidentally. Store owners must confirm where values reside and the real
checkpoint cost before the defaults ship.

Registry HTTP requests run on shard 0. The produce check runs inside the verifying walk on the shard that owns the
partition, so it costs no second pass over the frames, and it reads a local id set that holds each id with its schema
type. When the walk finds an id that the set lacks, the partition rejects the batch without waiting, and the connection
shard waits for metadata beside `wait_for_partition_routable` and submits the batch once more. The partition's request
path never waits on metadata. If every shard can read the store, the id set comes from store snapshots. Otherwise
registration and deletion publish the set beside replicated topic metadata. The valid set includes active and
soft-deleted versions and is replaced atomically at each store commit position.

### The produce path and batches

An opted-in topic rejects the whole batch when any message fails the schema-id check. Partial acceptance is outside this
proposal because it needs per-message outcomes and retry semantics that avoid duplicating accepted messages. A batch may
contain different valid ids.

The server reads the `format` and `schema` fields of each message header while it walks the batch to verify checksums.
It does not read the payload. The check runs after authorization and before encryption or replication. It validates
every message and collects every error before rejecting the batch. The binary reply carries one of the new statuses
below, and the server log names each offending message position and id without logging payload bytes. After any
rejection the partition end offset is unchanged.

| Status | Code | Retryable | When |
| --- | --- | --- | --- |
| `MissingSchemaId` | 16000 | No | A message on a bound topic has a zero `schema` and is not a Kafka tombstone. |
| `InvalidSchemaId` | 16001 | No | A message on a bound topic carries an id that the bound subject does not have. |
| `InvalidSchemaFormat` | 16002 | No | `format` is not the type of the schema that the id names. |
| `InvalidSchemaFields` | 16003 | No | `format`, `schema` or the message-index bytes are malformed on a topic with `message_schema_fields`. |
| `SchemaMetadataTimeout` | 16004 | Yes | The node did not apply the metadata it waited for in time. |
| `SchemaFieldsUnsupportedByClient` | 16005 | No | A client whose protocol version predates the fields polls a topic with `message_schema_fields`. |

The 16000 range is new and holds only schema errors. The numbers are proposals until the implementation reserves them.

Server-side stream encryption rebuilds each frame header when it encrypts a batch on ingest and decrypts it on poll, in
`encrypt_batch_request` and `decrypt_batch_record`. Today both copy only bytes 8 to 40 of the frame and leave the rest
zero. Both must copy bytes 40 to 48 unchanged, and an encrypted-stream round trip covers the fields.

The field checks run only at produce admission. `BatchMessageHeader::decode` and every path that reads a stored or
transferred batch, including segment recovery, state transfer, tiered upload and placed reads, verify the message
checksum, which covers the eight bytes, and accept any value in them. A `format` value from a later release then never
turns a durable batch into apparent damage, and the read paths pay nothing for the check.

On a topic without `message_schema_fields`, admission rejects nonzero bytes with `InvalidReservedField` (4101), as it
does today. On a topic with it, `format` must be zero or a defined value, and `schema` must be at most 2^31-1 because
the Kafka gateway turns it into a positive signed Confluent id. The three message-index bytes must be zero unless
`format` is Protobuf. For Protobuf they must hold one complete encoded array of message indexes followed by zeros, or
`FF FF FF`. A message that fails this check is rejected with `InvalidSchemaFields`.

#### The schema-id check on a bound topic

A binding is the topic option `schema_subject`, which names the subject and requires `message_schema_fields`. Both
options are critical, so a node that does not know them refuses to serve the topic instead of serving it without
enforcement. On a topic without a binding the server does not check `schema`. On a bound topic it applies the table
below. An id is associated with the bound subject when an active or soft-deleted version of that subject has it.

| Message on a bound topic | Required first-release behavior |
| --- | --- |
| `schema` holds an id associated with the bound subject, and `format` is that schema's type | Accept. The payload and the user headers are not read. |
| `schema` holds an id associated with the bound subject, and `format` is anything else | Reject with `InvalidSchemaFormat`. |
| `schema` holds any other nonzero value | Reject with `InvalidSchemaId`, after the single wait for metadata described above. |
| `schema` is zero, with a `kafka.v` mapping version the server supports, `kafka.value=null` and a payload length of one | Pass as a Kafka tombstone without an id. |
| `schema` is zero in any other message | Reject with `MissingSchemaId`. |

The server compares `format` with the schema's type because the Kafka gateway uses `format` to rebuild a record value on
fetch. It does not check that the message indexes select a message that the schema declares. That check needs the
descriptors and belongs with payload validation.

The tombstone row is the only case in which the check reads user headers, and it reads them only for a message without
an id. Any producer can imitate `kafka.v`. The convention detects storage format, not producer identity. This does not
weaken an authorization boundary because schema-id validation is not payload validation and a producer with write
permission can already pair a known id with arbitrary bytes. Treating a marked null value as a tombstone is consistent
with that threat model. Topics without a binding never interpret these headers.

#### The Confluent prefix at the Kafka gateway

The gateway learns from a topic's options whether the topic is bound. On a bound topic it applies the table below to
each record value before it sends the batch to Iggy. On any other topic it stores the value unchanged, as it does today.
In this section the prefix of a record value means its first five bytes and, for Protobuf, the message indexes that
follow them.

A Protobuf record value has message indexes after its first five bytes and an Avro value has none, so the gateway needs
the schema type of each id. It reads the type from the registry the first time it sees an id and keeps it, because an id
never changes its type. It makes that request as the Iggy user it produces with, whose `send_messages` permission on the
bound topic covers the schemas of that topic's subject.

| Record value produced to a bound topic | Gateway behavior |
| --- | --- |
| Null | Store the tombstone as today, with `schema` zero. |
| Byte 0 zero, then the id of a schema that is not Protobuf | Remove the five bytes, set `schema` to the id and `format` to the schema's type, and store the rest as the payload. A value of exactly five bytes leaves an empty payload, which is valid for a format such as an empty Avro record. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes of at most three bytes | Remove the five bytes and the indexes, set `schema` and `format`, copy the indexes to the header and store the rest as the payload. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes longer than three bytes | Remove the five bytes, set `schema` and `format`, set the three message-index bytes to `FF FF FF` and store the rest as the payload, which then begins with the indexes. |
| Byte 0 zero, then the id of a Protobuf schema, then message indexes that are cut short | Refuse the record. |
| Byte 0 zero, then an id for which the registry returns no schema | Refuse the record. |
| Shorter than five bytes, including empty | Refuse the record. |
| Byte 0 not zero, or an id that is not positive | Refuse the record. |
| Any value in a record with the `__value_schema_id` GUID header | Refuse the record as unsupported in this release. |

When the gateway refuses a record, the produce response reports a non-retryable error for that partition. It reports the
same when Iggy rejects the batch with `InvalidSchemaId`. If the gateway cannot reach the registry for an id it has not
seen, the produce response reports a retryable error. A record that needs the gateway's envelope follows the same rules.
The gateway removes the prefix from the value before it builds the envelope, so the server does not have to decode the
envelope. Record keys are stored unchanged, and key subjects are not enforced in this release.

On fetch the gateway rebuilds the record value of every message whose `schema` is not zero, whether the gateway or an
Iggy client wrote it. It does this from the stored message alone, without a request to the registry. The value starts
with a zero byte and the id as four big-endian bytes. When `format` is Protobuf and the three message-index bytes are
not `FF FF FF`, the encoded indexes from the header come next, without the zeros that follow them. The payload, or the
value held in the envelope, comes last. A message with a zero `schema` is served as it is today. That covers tombstones,
topics that were never bound, and values with a prefix that were stored before a topic was bound. This depends on the
stored message and not on the current binding, so removing a binding does not change what a Kafka consumer reads from
earlier messages.

The gateway's view of a binding can be out of date. If it sends a value with its prefix to a topic that was just bound,
Iggy answers `MissingSchemaId`. The gateway then reloads the topic's options, removes the prefixes and retries once. If
it removes the prefix for a topic that was just unbound, the message is stored with its id and is still served correctly
on fetch.

### Permissions

Registry permissions reuse the existing topic checks. Changing a subject's schemas, compatibility settings or mode
requires `Permissioner::update_topic` on every topic already bound to it. An existing subject with no bindings requires
global `manage_streams`. Creating an unbound subject, including an import registered automatically by a serializer, also
requires global `manage_streams`.

To bind or rebind a topic, the caller needs `Permissioner::update_topic` on that topic and permission to manage the
destination subject if it exists. Iggy checks the existing bindings before adding the new one. Otherwise a topic manager
could gain control of an unbound subject simply by attaching a topic. Unbinding requires `Permissioner::update_topic` on
the topic. As with Iggy's other metadata writes, the server checks permissions when applying the operation, including
after a concurrent change to permissions or bindings.

A caller that passes `Permissioner::poll_messages` on a bound topic can read the subject and the pinned versions it
imports, including soft-deleted history needed for replay. That check already accepts global `read_streams`,
`read_topics` and `manage_topics` as well as per-topic grants, so anyone who can poll a bound topic can decode it.
Global `manage_streams` can read every subject.

A producer with only `send_messages` on a bound topic can look up a registered schema under that subject and fetch
the schema and its pinned imports. Iggy uses the existing `Permissioner::append_messages` check. With
`auto.register.schemas=false`, `POST /subjects/{subject}` looks up a schema. `POST /subjects/{subject}/versions`
registers one and requires management permission. If an order pins version 3 of `payments-types`, the producer can
look up or fetch version 3 through that order. This grant excludes other versions of `payments-types`, subject
listings, changes to schemas and polling messages.

For lookups and fetches, the server checks the caller's permissions against the current bindings and follows the
stored references. A shared id alone gives no access to another subject's versions.

For `GET /schemas/ids/{id}`, the registry checks that the caller can fetch at least one version with that id. A
`subject` query restricts both authorization and the returned association to that subject. The response contains
the first submitted text among versions the caller may fetch within that scope, along with its references.
Returning the first text globally could expose comments from a different team sharing the same id.
`/schemas/ids/{id}/versions` returns only readable pairs and returns 40403 when none remain. Subject and version
listings are filtered the same way.

`referencedby` returns only dependent ids the caller can read. A delete that encounters any dependent the caller cannot
manage fails with 403 instead of hiding that dependent and allowing an unsafe deletion. Reference resolution during
registration requires read access to every pinned dependency through the rules above.

### Format order and serializers

The first release stores and checks [Protobuf](https://protobuf.dev/) and
[Apache Avro](https://avro.apache.org/docs/1.12.0/specification/), in that order. The first Iggy serializer
abstraction is added to the Rust SDK with Protobuf and Avro implementations. An Iggy serializer writes the id to the
`schema` header field, the schema's type to `format` and, for Protobuf, the message indexes to the three bytes after
them. It writes the encoded message to the payload. Message indexes longer than three bytes go in front of the message
in the payload, with `FF FF FF` in the header. An Iggy deserializer reads the id and the format from the header, and
the message indexes from the header or, in that case, from the payload. Serializers for the other SDKs remain additive
follow-up work.

The external-client compatibility claim is limited to a set of tested client versions. Confluent's Java Protobuf and
Avro serializers, version 8.1.1, are the required initial cases. They call the registry routes directly and produce and
consume through the Kafka gateway on a bound topic. Python and .NET clients enter the claim only after their versions
and equivalent round trips are pinned in the integration suite. No other client or GUID-header workflow is implied.

After the Protobuf and Avro compatibility tests pass, format work continues immediately with
[JSON Schema](https://json-schema.org/specification), then [Apache Thrift](https://thrift.apache.org/docs/idl).
Thrift extends the same operations with one additional schema type value and uses `format` 4.

A brief registry outage need not interrupt a consumer that has already resolved the writer schema. The Iggy client
can reuse the descriptor and pinned imports cached for that registry and id. A loaded Protobuf class is usable when
the client has verified that association. For an unfamiliar id, the class name alone cannot identify the writer
version. The client retries the lookup when the registry is available.

### Validation and later record kinds

A later phase can check payloads against field-level rules written inside schemas. Canonical forms retain unknown
annotations, an annotation change creates a version, and the format interface leaves room for a payload check
beside compatibility. Client-side checks avoid decoding bytes but still pay traversal and rule-evaluation cost.
Broker-side checking needs separate measurements and design.

Version records reserve `metadata` and `ruleSet` without accepting behavior that the first release cannot execute.
Each stored record also names its kind, allowing later mapping and projection records to sit beside schemas without
reinterpreting schema keys. Those later records need their own identity, compatibility, and permission designs. The
reserved kind field does not presume them.

Hard-deletion rules keep writer schemas available while a topic is bound. This preserves the descriptors needed by a
future payload validator for current enforcement. Unbound historical data still requires the same operational care as
it does for deserialization.

### The web interface

Operators will want to browse subjects, versions, and references. Screens follow as separate work against the API.
Editing compatibility from a screen waits until the API permission rules have shipped.

### Wire, storage, and SDK compatibility

The `format` byte, the schema id and the message indexes occupy the eight reserved bytes at offsets 40 to 47 of the
48-byte message frame, and at offsets 56 to 63 of the 64-byte message header that the SDKs expose. Byte 0 of the eight
is `format`, bytes 1 to 4 are `schema` in little-endian order, and bytes 5 to 7 are the message indexes. The frame keeps
its size and layout, and the message checksum already covers those bytes. Topic segments, batches and payloads keep
their format. A message stored before the fields are defined has zero in those bytes and reads as a message without a
schema id.

#### Rollback and activation

An older build does more than refuse a client batch that sets the fields. Every path that decodes a stored or
transferred batch rejects a frame whose reserved bytes are not zero, and segment recovery treats such a batch as damage.
An older build that walks a segment holding batches with ids truncates them as a torn tail, or refuses the partition
when an older batch follows them. A rollback of the binary after the first id is stored could therefore lose
acknowledged messages.

The fields therefore stay inactive until the cluster activates them, and activation cannot be undone.

1. Before activation every topic rejects nonzero bytes at admission, as today. A rolling upgrade and a rollback stay
   safe while no message carries an id.
2. The first metadata operation that sets `message_schema_fields` on any topic activates the cluster. Binding a topic
   sets the option, so the first binding also activates it.
3. Each node replaces its storage-format marker before it applies that operation, as the build that introduced
   `IGGY-REVISION-CHECKSUMS-1` did. An older build then refuses the whole data directory at boot instead of reading
   segments with ids as damage. A node that crashes between the marker write and the apply writes the marker again when
   it replays the operation.
4. Rolling back an activated cluster means restoring a backup taken before activation, which discards every write
   accepted after it. The upgrade guide says so, and the server reports whether the cluster is activated.

#### Server versions

The registry and binding operations are new metadata operations that an older build cannot decode, so the release that
adds them bumps `REPLICA_WIRE_REVISION`, as revisions 7 and 8 did for earlier operations. A release with another
revision cannot be listed in `RELEASE_COMPATIBILITY`, so an older node cannot join a cluster of the new release. The
first release with the registry therefore needs a coordinated upgrade even before activation. Operators stop all nodes,
back up the cluster and upgrade every node before resuming writes. Each node must be able to finish an interrupted
migration on restart. Restoring the backup discards writes accepted after the backup. If the registry state changes the
metadata snapshot format, `SNAPSHOT_FORMAT_VERSION` advances as it did for format 23, and
`MIN_READABLE_SNAPSHOT_FORMAT_VERSION` keeps an older node from restoring a snapshot it cannot read.

#### Clients

Older SDKs reject a polled frame whose reserved bytes are not zero and stop decoding the rest of the batch, so one
message with an id would stall every older consumer of that partition. The release bumps `IGGY_PROTOCOL_VERSION`, and
the server already learns each client's protocol version at login. A topic with `message_schema_fields` refuses a poll
from a client with an older protocol version with `SchemaFieldsUnsupportedByClient`, so that client fails with a clear
error at the first poll instead of stalling at the first message with an id. The Kafka gateway and the connectors
runtime reach Iggy through the Rust SDK and pass the same gate. Topics without the option are unaffected.

All nine SDKs, Rust, Node.js/TypeScript, Go, C#, Java, Swift, Python, C++, and PHP, gain the three header fields, the
two topic options, the new statuses, and retry classification. Python, C++, and PHP may wrap Rust implementations, but
each exposes and tests its own API. Serializers remain optional.

In the Rust SDK, `IggyMessageHeader` replaces `reserved: u64` with `format: MessageFormat`, `schema_id: u32` and
`message_indexes: [u8; 3]`. `MessageFormat` has the variants `Unspecified`, `Json`, `Avro`, `Protobuf`, `Thrift` and
`Unknown(u8)`, so a consumer can read a value that a later release defines. The other SDKs use the same names in their
own casing. Every SDK exposes `reserved` publicly today, and removing it breaks code that builds a header literally, so
each SDK keeps a deprecated `reserved` accessor that packs the three fields for one release. An SDK that sends the
fields to a server that answers `InvalidReservedField` (4101) reports that the server or the topic does not accept
schema fields, not the generic reserved-field error.

### Implementation order

1. Add registry records, revisions, quotas, the format interface, and Protobuf against the generic store interface,
   with a temporary implementation behind it. Include tests with expected canonical forms.
2. Add the HTTP protocol surface, permissions, import mode, deletion, and Avro. Test both Java serializers.
   Once both pass, work on JSON Schema and Thrift can proceed alongside the remaining steps.
3. Define the `format`, `schema` and message-index fields of the message header in the server and the Rust SDK. Add the
   Rust serializer abstraction and Protobuf and Avro serializers on top of it.
4. Add topic binding and the schema-id check on produce. Make the Kafka gateway read schema types from the registry and
   remove and restore the prefix on bound topics. Carry the header fields, options, error mappings, and shared tests
   through all nine SDKs.
5. Replace the temporary store implementation with the Iggy key-value store behind the same interface, including any
   required storage migration, and complete the store contract tests against the finished store before release.
   Additional serializers and web screens follow later.

### Testing

The test cases using version 8.1.1 of Confluent's Java Protobuf and Avro serializers register a schema, send a framed
order through the Kafka gateway to a bound topic, and decode it with an empty consumer cache. The stored message must
carry the id, the format and the message indexes in its header and only the encoded order in its payload. A Rust
consumer reads the same order with an Iggy deserializer, and a Java consumer decodes an order that a Rust producer
wrote. A second run disables auto-registration and checks lookup of an existing schema.
Simple schemas exercise auto-registration. Reference cases pre-register dependencies unless the test user has the
cluster-wide authority required for new unbound subjects.

Framing tests check the message-index bytes for `[0]`, `[1, 0]`, the largest indexes that fit in three bytes and a
message nested two levels deep, whose indexes stay in the payload. They cover messages sent by an Iggy client and
records sent through the gateway. Each test verifies the decoded message type and compares the record value a Kafka
consumer receives with the bytes its producer sent. Reordering the top-level messages must give the reordered schema a
distinct id if accepted. Old records must still decode to their original types.

The Protobuf round trip includes a separately registered import. After a dependency gains a new version, a fresh
consumer must still decode using the pinned version. Registration must fail when the pin exists but lacks the imported
type. Tests cover a non-default reference subject and both settings of `skip.known.types`. Avro registers the same
dependencies in another order and must preserve the id.

Protocol tests cover content types, encoded slashes, `normalize`, `deleted`, `permanent`, `verbose`, unsupported
fields, every documented error shape, and base URLs containing the route prefix. Strict and semantic subjects
register comment-distinct texts in both orders and verify global-id reuse plus exact subject-version text.
Canonicalization tests cover comments, import and option order, annotations, unknown options, message indexes, Avro
defaults and logical types, and upgrades that introduce a new canonicalization version.

Deletion tests cover last and shared global ids, subject configuration removal, version-number reuse, active and
soft dependents, and bound-subject refusal. A reader with an empty cache must still resolve a soft-deleted order
and its soft-deleted import after an attempted permanent deletion of the import. Permission tests use one id shared
by readable and unreadable subjects and verify that listings omit unreadable subjects. A lookup by id must not
return comments from a version the caller cannot read.

Test a producer with only `send_messages` and auto-registration disabled. Start with an empty cache and fetch an
order and its pinned imports. Registration, polling and lookup of an unrelated dependency version must fail. A
topic manager must also be unable to bind an existing subject they cannot manage, even if another caller creates it
between the initial check and the write.

Produce tests on a bound topic cover mixed valid ids, a zero `schema` field, an unknown id, an id that belongs to
another subject, a `format` that is not the schema's type, an undefined `format`, message-index bytes that are not a
complete encoding, and marked tombstones with and without the one-byte payload. Gateway tests cover record values of
zero through four bytes, exactly five bytes, bad magic, an id that is not positive, an id the registry does not know,
message indexes that are cut short, a registry that cannot be reached, GUID headers, null and empty values, plain and
enveloped records, and a binding that changes between two produce requests. Fetch tests read messages written by an Iggy
client, by the gateway, and before the topic was bound. Every rejected batch leaves the partition end offset unchanged.
Binding updates race with produce, and an acknowledged rebind takes effect on every shard.

Activation tests start a cluster on the previous release, upgrade it and roll one node back before activation. They
check that the previous release refuses an activated data directory at boot, that a node crashing between the marker
write and the apply finishes activation on restart, and that no stored batch is truncated or refused on any of these
paths. Client tests poll a topic with `message_schema_fields` with an older protocol version and expect
`SchemaFieldsUnsupportedByClient`, send fields to an older server and expect the clear unsupported error, and round trip
the fields through an encrypted stream.

Store contract tests run against the temporary implementation during development and are completed against the
finished Iggy key-value store before release. They cover concurrent registration, normalization and compatibility
changes, import races, deletion racing a dependent, crash recovery, and id exhaustion. The deterministic simulator
covers revision conflicts, crash points, waits for metadata, and changes to topic bindings. Real clusters cover HTTP
clients, gateway envelopes and prefixes, consumers on an older SDK, permissions, storage migration and restore, and
produce latency. Benchmarks report local hits, a newly registered id on a lagging node, a genuinely unknown id, and
checkpoint time at each quota boundary.

Compare a metadata snapshot containing the schema bodies with one that references immutable bodies already
persisted by the key-value store, if it supports that layout. Keep registration and binding changes in the same
metadata sequence. In the second layout, the bodies must survive the same failures as the records that reference
them and travel with backups and state transfer. The store must persist each body before publishing its id and keep
it as long as a recoverable snapshot or journal entry needs it.

For each layout, register a schema, append an order and restart before and after a metadata checkpoint. Interrupt a
snapshot write and repeat with a change of primary and a lagging replica. A consumer with an empty cache must
decode every acknowledged order with the original writer schema and imports. Measure checkpoint bytes and duration,
recovery time, and 99th-percentile latency for metadata writes and appends on bound and unbound topics. Compare
these with the same workload on an empty registry.

## Drawbacks

The server gains a parser and compatibility checker for every format, and each must stay correct as its format evolves.
Canonicalization versions make upgrades explicit, but they also leave the registry maintaining old algorithms for
lookup and replay.

Registration becomes a producer dependency. Auto-registration needs manage authority, and recursive registration of a
new unbound reference subject needs cluster-wide management. Many deployments should pre-register schemas instead,
which is operational work that an external registry also requires but that this proposal does not eliminate.

Mirroring an existing protocol means living with soft deletes, numeric errors, subject naming, and client-specific
behavior. Semantic matching by default is a deliberate divergence. Strict subjects can retain several texts for one
global id, so tooling that expects id lookup to return their exact submitted bytes must use subject-version reads.

Carrying the id in the message header changes the message header type of every SDK, and older nodes and SDKs reject a
message that sets it. Activation is one-way: after it, the only way back to an older release is a backup taken before
activation. Consumers of a topic have to upgrade before its owner enables the fields. Confluent serializers work for
producing and consuming only through the Kafka gateway, and the bytes stored for a Kafka record on a bound topic differ
from the bytes its producer sent.

The proposal gives all eight reserved bytes a meaning, three of them only for Protobuf. A later header field would have
to use those three bytes under another `format` value or find room elsewhere. The Kafka gateway has to read the type of
each new id from the registry before it can store a record on a bound topic. It therefore needs the registry's HTTP
address, and the first record with each id waits for that lookup. A Protobuf message whose indexes do not fit in three
bytes keeps them in the payload, so a deserializer has to read them from either place.

Protecting soft-deleted dependents adds a deletion constraint for clients. To permanently remove a shared type,
an operator must first permanently remove every version that pins it, including soft-deleted history.

When a shard cannot find an id, the batch may wait for the node to catch up with the metadata primary. Repeated
attempts to send a well-formed but unknown id can incur that cost each time.

Registry HTTP requests compete with other metadata operations on shard 0. Storing schema bodies and original texts
with the metadata increases memory use. It also increases checkpoint time unless the store writes only changed
records, as stream checkpoints now do. Iggy normally starts a background checkpoint when half the metadata journal
has committed since the previous checkpoint. If the journal nearly fills, metadata writes can wait for a checkpoint.

If the key-value store requires a coordinated upgrade, operators need downtime and a backup they can restore.

## Rationale and alternatives

### Why host the registry inside Iggy

External options include Karapace backed by Kafka and Apicurio backed by a database. Adding log compaction to the
gateway would help Kafka-backed registries, but it would not provide a local produce check, Iggy permission mapping,
or coordinated deletion rules.

Embedding the registry makes those properties available and lets existing clients keep their serializers. The cost
is new metadata state, parser maintenance, shard-0 work, and a possible storage migration.

### Why the id is in the message header

Iggy reserves eight bytes in every message header, and [discussion 2554][discussion-2554] sketched a schema id among
them. Using that field keeps the leading zero byte and the id out of the payload. An Avro payload is then exactly the
encoded record, and a consumer that never contacts the registry reads it unchanged. The server reads the id from a
header it already reads for every message, and the check still works when a client encrypts the payload and the user
headers. The message checksum already covers the field.

Existing Kafka clients expect the id in front of the record value, and the gateway provides that. It already stores
records in Iggy's own format so that Kafka and Iggy clients can use the same topic, and the Confluent prefix becomes one
more part of that mapping. Storing the prefix in payloads would let the gateway store Kafka record values unchanged, but
every Iggy client would then write and remove the Confluent prefix.

Protobuf message indexes are in the header for the same reason. One schema id covers a whole Protobuf file, as it does
in Confluent Schema Registry, so each message has to say which message type it holds. In front of the payload, the
indexes would give every Protobuf payload at least one byte that is not part of the message, usually a single zero, and
a consumer that decodes the payload directly would have to know to skip it. Confluent's serializers make the same choice
when they carry the schema GUID in a record header. They put the message indexes in that header and leave only the
serialized data in the record value. The cost is at the gateway, which has to learn each id's schema type before it can
tell whether message indexes follow the id.

### Other decisions and their alternatives

| Decision | Alternative | Why not the alternative |
| --- | --- | --- |
| Mirror the subject protocol | An Iggy-only protocol | Existing serializers and registration scripts would need replacement before using Iggy. |
| Carry the id in the reserved header field | Carry it in front of the payload | Every Iggy consumer would remove the Confluent prefix, the produce check would read payload bytes, and client-side encryption would hide the prefix from that check. |
| Carry the id in the reserved header field | Carry it in an Iggy user header | The server would parse the user headers of every message to find a reserved key, the key and value cost more bytes than the header field, and client-side encryption hides user headers too. |
| Remove and restore the prefix at the Kafka gateway | Store Kafka record values unchanged | An Iggy producer could not write a message that a Confluent deserializer reads without adding the prefix itself, and one topic would hold the id in two places. |
| Carry Protobuf message indexes in the last three header bytes | Leave them in front of every Protobuf payload | Every Protobuf payload would begin with at least one byte that is not part of the message, so part of the Confluent prefix would stay in the payload. The gateway would not need schema types. |
| Carry Protobuf message indexes in the last three header bytes | Carry them in an Iggy user header | The header would need a reserved key and more bytes in each message, a consumer would parse user headers before it could decode a payload, and the gateway would need schema types either way. |
| Keep one schema id for a whole Protobuf file | Give each message type its own id | An id would not mean what it means to Confluent clients and registries, and ids imported from another registry could not keep their numbers. |
| Leave message indexes longer than three bytes in the payload | Refuse them | A record that a Confluent serializer can produce would fail on a bound topic. |
| Separate global canonical identity from version text | One body per subject or one body globally | The first duplicates global ids. The second cannot represent strict subjects. |
| Resolve references from the registry | One flattened payload per registration | Flattening moves work onto every producer and loses the record of which shared versions each schema uses. |
| Keep registry data in the key-value store | An internal compacted topic | Iggy has no compaction, and a private storage engine would duplicate metadata durability. |
| Block hard deletion while bound | Scan retained messages for ids | A full topic scan is unbounded work and still needs coordination with concurrent produce. |
| Reject nonempty rules in the first release | Store and ignore them | Successful no-op rules would tell clients that governance or migration behavior exists when it does not. |

### The impact of not doing this

Iggy operators keep attaching a separate registry or agreeing on schemas out of band. Existing serializers can still
work with that external service, but Iggy cannot enforce ids locally or tie schema lifecycle to topic lifecycle.

## Prior art

- Confluent Schema Registry defined the subject and version protocol and the compatibility levels that this proposal
  mirrors, and the payload-prefix format that the Kafka gateway accepts and serves. Since Confluent Platform 8.1.1 its
  serializers can instead carry a schema GUID in a record header, together with the Protobuf message indexes, so that
  the record value holds only the serialized data. Public documentation and observable client behavior form the
  compatibility target. No code or text comes from implementations under licenses that the Apache Software Foundation
  cannot accept.
- Apicurio Registry implements the same protocol beside a native API under the Apache-2.0 license. Its Kafka serializers
  can write the schema identifier to record headers instead of the payload. Its tests cover
  conflicting Protobuf definitions reached through separate imports and nested Avro references supplied out of
  dependency order. [Protobuf validation tests](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/util-provider/src/test/java/io/apicurio/registry/rules/validity/ProtobufContentValidatorTest.java#L141)
  and [Avro reference-order test](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/avro/src/test/java/io/apicurio/registry/avro/content/canon/AvroContentCanonicalizerTest.java#L45)
  inform the test corpus.
- Redpanda ships a registry inside the broker, demonstrating the operational value of sharing a deployment.
  [Redpanda Schema Registry](https://docs.redpanda.com/streaming/current/manage/schema-reg/schema-reg-overview/)
- Karapace implements the same protocol as a standalone Apache-2.0 service and is the simplest external alternative
  when broker integration is unnecessary.
- The AWS Glue Java serializer illustrates the cost of unresolved Protobuf imports. Versions 1.1.25 and 3.0.1 emit an import
  in schema text without a registered version pin, and their reader cannot resolve a team's separate `money.proto`.
  Iggy follows Confluent-style name, subject, and version references instead.
  [Glue 1.1.25](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/1.1.25/),
  [Glue 3.0.1](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/3.0.1/), and the
  [AWS registration API](https://docs.aws.amazon.com/glue/latest/webapi/API_RegisterSchemaVersion.html).
- `buf.validate` and the protovalidate libraries are prior art for later payload rules only.

### Protocol and client references

- [Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html) covers the
  subject, version, configuration, compatibility, response, and error shapes.
- [Serialization formats and wire framing](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format)
  covers numeric ids, Protobuf indexes, normalization, and the alternative GUID header.
- [Schema deletion and recovery](https://docs.confluent.io/platform/current/schema-registry/schema-deletion-guidelines.html)
  covers soft and hard deletion, global-id lifetime, and version numbering.
- [Schema migration](https://docs.confluent.io/platform/current/schema-registry/installation/migrate.html) covers
  subject-level and global import mode.
- [Schema Registry client configuration](https://docs.confluent.io/platform/current/schema-registry/sr-client-configs.html)
  lists client credentials and TLS settings.

## Unresolved questions

- For the separately tracked key-value store, can it commit a subject change and a topic binding together, and let
  a lagging node wait for that commit?
- Can each shard read the ids locally? What limits apply to a complete write, including schema text, descriptors and references?
- Which snapshot layout meets the recovery and latency requirements? Do the journal or snapshot changes require a coordinated upgrade?
- What measured registry sizes and produce latencies should replace the starting quota values, and should those
  defaults be global server settings or per-tenant limits when Iggy gains tenant accounting?
- Should later Iggy-specific binary registry commands be added for SDK efficiency? They are not needed for the
  first-release HTTP compatibility target and would add work to every SDK.
- Is the split of the reserved header bytes sketched in [discussion 2554][discussion-2554] still the intended one, and
  are 1 for JSON, 2 for Avro, 3 for Protobuf and 4 for Thrift the right `format` values?
- Can Protobuf message indexes take the three bytes that the sketch left reserved? If some of those bytes should stay
  reserved, the indexes can use fewer bytes and leave more paths in the payload, or stay in front of every Protobuf
  payload.
- Should message indexes that do not fit in the header stay in the payload, as proposed, or be refused so that a
  Protobuf payload is always exactly the encoded message?
- Should the Kafka gateway read schema types over the registry's HTTP routes, as proposed, or through the binary
  protocol it already uses?
- Should activation follow the first `message_schema_fields` option, as proposed, or need a separate administrative
  command?
- Should a message whose prefix the gateway removed take a new `kafka.v` mapping version, so that an older gateway build
  refuses it instead of serving it without its prefix?

The deterministic simulator covers registration and deletion races, crash recovery, waits for metadata, and changes
to topic bindings. Real infrastructure covers serializer compatibility, HTTP behavior, gateway codecs, storage
migration, permissions, and produce cost. Partial batch acceptance, payload validation, dead-letter handling, bulk
migration tooling, additional naming strategies, and web screens remain outside this proposal and need their own
designs.
