- Feature Name: `schema_registry`
- Start Date: 2026-11-18
- RFC PR: [apache/iggy#0000](https://github.com/apache/iggy/pull/0000)
- Discussion: [apache/iggy#0000](https://github.com/apache/iggy/discussions/0000)
- Iggy Issue: [apache/iggy#0000](https://github.com/apache/iggy/issues/0000)

## Summary

This proposal adds a schema registry to the Iggy server. Producers register Protobuf and Avro schemas under a subject,
and the registry checks each new version against that subject's compatibility rule. Existing serializers can use a
defined Confluent-compatible subject and version API on Iggy's HTTP listener and write the schema id into the message
payload. Consumers use that id to retrieve the writer schema. A topic owner can bind a topic to a subject so Iggy
checks the schema ids in each batch before appending it. Work on JSON Schema and Thrift begins immediately after
Protobuf and Avro pass the compatibility tests.

## Motivation

Kafka applications using registries such as Redpanda and Apicurio can keep the serializers they use with Confluent
Schema Registry. The shared conventions let teams serialize and read each other's events consistently. Iggy proposes
to support the same [registry API][registry-api] and [schema id wire format][wire-format].

A Java producer that registers `orders-value` could use Iggy's registry and Kafka gateway. To replay existing records,
the operator first imports the writer schemas and their dependencies, preserving the original ids and pinned versions.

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
    P->>T: Id + payload (every message)
    T-->>C: Id + payload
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
by subject and version returns the exact submitted text. Fetching by id returns the first text registered for that
id.

### The message framing

The first release supports the Confluent format that puts the numeric schema id in the payload. Clients configured to
put a schema GUID in a Kafka header must select payload-prefix mode.

| Bytes | Meaning |
| --- | --- |
| 0 | Zero marks the framing version. |
| 1 to 4 | The schema id is a positive, signed 32-bit integer written big-endian. |
| 5 onward | Protobuf message indexes, when applicable, followed by the encoded message. |

Protobuf message indexes select a type by its position in the descriptor. The path `[1, 0]` selects the first
nested message of the second top-level message. The length and indexes are `2, 1, 0`, which encode as the hex bytes
`04 02 00` using zigzag varints. The path `[0]` has a shorthand encoding of `00`. Reordering message declarations
can change what an index selects, so Iggy preserves their order. Avro has no message indexes.

### Registering and reading back

The orders producer registers its first Avro schema with this request.

```text
POST /subjects/orders-value/versions
{
  "schemaType": "AVRO",
  "schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}"
}
```

In this example the response is `{"id":42}`. A consumer reading an order with that id fetches its writer schema with
`GET /schemas/ids/42`, even after version 2 becomes the latest version under `orders-value`. Registering a schema is a
management operation, so a producer that can only send messages cannot register one by itself. The reference section
defines the exact permissions.

### Compatibility rules and errors

Each subject carries a compatibility rule. The default rule is `BACKWARD`, which means consumers using the new schema
must still read data written with the previous one. Subjects can choose another rule, and a global default covers
subjects without an override. A failed registration stores nothing.

Suppose the team adds a required Avro `currency` field without a default. Yesterday's orders have no value for it.
Under `BACKWARD`, registration returns HTTP 409 with an `error_code` and a `message` explaining the
incompatibility. The team can test the change without registering it and request details with `verbose=true`.

### Enforcement is opt-in per topic

A topic owner opts in by binding the topic to a subject. If any non-null value in a batch lacks a valid prefix or
carries an id outside that subject, Iggy rejects the whole batch. Soft-deleted versions still count. Kafka
tombstones pass. The check covers the schema id. Payload validation belongs to a later phase.

Binding a new subject creates it with inherited settings. It accepts non-null values once its first schema is
registered. A binding applies to new writes. An owner can change or remove it, and Iggy acknowledges the change
once every shard has applied it. A bound subject and its versions are protected from permanent deletion.

## Reference-level explanation

### Integration with the existing server

Verified on `master @ 9aa22b7fa`.

- Master has no key-value store. Replicated metadata is a set of typed state machines for users and streams. One
  consensus group orders their operations, shard 0 applies them, and every shard reads a local copy.
- Every node tracks the highest metadata operation it has applied. A request can name the operation it needs, and the
  node holds the request until it has applied that operation or answers with a retryable error. The Rust SDK stamps
  each request with the highest commit it has seen.
- The HTTP listener runs on shard 0 and accepts bearer credentials as a JWT or a personal access token. Its default
  request limit is 2 MB. A follower relays a control-plane write to the metadata primary.
- The server never inspects a message payload. On produce it walks each message to verify checksums and nothing else.
- A batch is accepted or rejected as a whole. A rejected binary request returns a status code with an empty body.
- Topic options form a closed catalog. A critical option must also appear in the resource's critical-keys marker on
  creation and update. A node that does not know a marked option refuses to serve the resource.
- The Kafka gateway is a separate process that reaches Iggy through the Rust SDK. Every gateway-written message has a
  `kafka.v` mapping-version header. The gateway stores a record value as the payload and the record key in `kafka.key`.
  A null or empty value becomes one zero byte with a `kafka.value` marker. Original Kafka headers use the `kafka.h.`
  prefix. A record that does not fit header limits uses an envelope marked by `kafka.envelope`.
- The `kafka.` namespace is a storage-mapping convention, not authenticated proof of origin. A native producer can
  write the same markers.
- The Rust SDK has no payload serializer abstraction. Messages take raw bytes.

### The first-release protocol surface

The compatibility claim covers the following operations and the payload-prefix wire format, not the entire Confluent
product API.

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

Absent, null, or empty `metadata` and `ruleSet` objects are accepted. A nonempty `ruleSet`, or a nonempty `metadata`
object, returns HTTP 422 with error code 42201 because phase 1 cannot honor the associated behavior. Version records still
reserve both fields for a later phase.

Missing subjects, versions, and schemas return HTTP 404 with codes 40401, 40402, and 40403 respectively. Invalid
schemas return HTTP 422 with code 42201. An incompatible registration returns HTTP 409 with code 409. A compatibility
test returns `{"is_compatible":false}` for that candidate and includes a `messages` array only with `verbose=true`.

Other errors include 42203 for an invalid compatibility level, 42204 for an invalid mode, 42205 for a forbidden
import, and 42206 for a reference or dependent conflict. Iggy-specific quota exhaustion uses 42207. Admission
overload returns HTTP 429 and is retryable. Storage, timeout, forwarding, and exhausted-id-space failures use
50001, 50002, 50003, and 50004 respectively. Codes 42207 and 50004 are Iggy extensions to the mirrored numbering.
Every registry error body has `error_code` and `message`. Binary
produce errors remain Iggy status codes with empty bodies.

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

The registry routes mount on the existing HTTP listener under one path prefix. Every supported client is tested with a
base URL that includes that prefix. A follower relays a registry write to the metadata primary as it relays other
control-plane writes.

Iggy uses its existing bearer authentication. For clients configured for HTTP Basic, the registry also accepts an Iggy
username and that user's personal access token in the password field over HTTPS. Both forms use the token owner's
permissions. OAuth deployment support is outside this proposal.

Subject names can contain a slash. The Java Protobuf serializer 8.1.1 sends subject `common/money.proto` as
`common%2Fmoney.proto` in the path, and the router must treat it as one path parameter. With auto-registration disabled,
the serializer still issues POST lookups that require read permission and cannot create a version.

A cold deserializer requests the root schema by id with the subject in the query string. The response includes the
reference list. For each import the client can fetch the pinned subject version with `deleted=true`, so replay can
resolve a soft-deleted dependency. Iggy's own serializers use the same HTTP routes in the first release.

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
stored fingerprint under a new algorithm. Semantic lookup canonicalizes the candidate under every supported algorithm
version and tries each corresponding fingerprint, newest first. Registration reuses an older matching global id when
one exists and uses the newest algorithm only for a genuinely new schema. Changing the canonical form requires golden
compatibility tests across the upgrade.

#### Semantic and strict matching

Semantic matching is the registry default. Strict text matching requires a subject override of `normalize=false`
through the mirrored subject configuration. A
request with `normalize=true` selects semantic matching. An omitted or false request flag uses the subject setting.
A change to that setting advances the subject revision.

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
unknown keywords, and deterministic JSON rendering before that format lands. Thrift canonicalization must define
defaults, namespaces, typedefs, includes, services, field ids, requiredness, and annotations. Neither format is claimed
to have a settled canonical form in this RFC.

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

Parsing and comparison run as cooperative tasks, not inside the replicated state-machine apply. They yield to shard 0's
reactor at bounded work intervals, and only the final conditional store commit enters metadata replication. Dependency
count, graph bytes, descriptor nodes, and compared versions all have hard limits under the quota rules below.

### Key-value store assumptions

The proposal assumes the key-value store the Iggy team is building for Iggy metadata. That store is the intended home
for registry records. The two efforts proceed at the same time, so this section states what the registry needs from
the store in one place. Those needs form a small generic interface. The registry codes against that interface rather
than against a particular storage engine, and the store team can check each requirement as the store takes shape.
Until the store is ready, a temporary implementation behind the same interface lets registry development and
serializer testing proceed. That implementation is development scaffolding only. It does not ship as a second storage
engine, and integrating the finished store means replacing the implementation behind the interface.

| Operation | What the registry needs |
| --- | --- |
| Read by key | Fetch a global schema, subject-version, configuration, or revision. |
| Scan a prefix | List subjects, versions, bindings, and reverse references in key order. |
| Conditional write | Test a bounded set of revisions and publish all registration changes atomically. |
| Durable commit | Match the failure durability of the topics whose messages carry registry ids. |
| Commit position | Establish freshness before an unknown-id response. |
| Bounded values | Store a 1 MiB schema text and account for it in memory and checkpoints. |
| Shard access | Give each producing shard a local active-plus-soft-deleted id set for each bound subject. |
| Delete by key | Remove individual version and global records during hard deletion. |

#### Revisions and atomic commits

Each subject has a revision advanced by registration, deletion, configuration change, mode change, and every binding
change. The global configuration and id counter have their own revisions. Each referenced version has a revision, and
each subject has a dependent-set revision advanced when a dependent is added or removed. Transactions test these
bounded revision keys rather than every historical version used by a transitive comparison.

A registration reads its inputs, parses and checks compatibility outside storage apply, then conditionally commits if
all revisions are unchanged. A conflict reruns the check. A new global schema writes its global record, fingerprint
lookup, id-counter update, and subject-version in one commit. An existing canonical schema reuses its global id. A retry
that matches an active subject-version returns that version without advancing history.

Deletion tests the same subject, version, and dependent-set revisions. A soft delete keeps the outgoing references.
Permanent deletion of a dependency and registration of a new dependent cannot both commit. Binding updates change the
subject revision and the topic's binding revision in the same metadata commit. A store with a separate commit sequence
must provide equivalent atomic coordination with topic metadata for this operation. An eventually consistent
reverse-binding index is not sufficient.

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

#### Freshness before an unknown-id answer

A producer can register over HTTP and immediately send on another connection. A consumer can also look up through a
different node or user, so no per-connection metadata floor covers every case.

If store writes share the metadata commit sequence, a miss causes the node to ask the metadata primary for its current
position, wait until it applies that position, and check again. If the store has its own sequence, it must provide the
equivalent current-position and wait operation. A timeout is retryable. This rule applies to registry reads and to
opted-in produce.

One produce batch collects all its missing ids and performs at most one freshness wait before rechecking them. A known
id never waits. Binding updates are acknowledged only after all shards apply them, so an acknowledged rebind or unbind
cannot be followed by a produce check using the previous binding.

#### Resource limits and shard access

The values below are starting points for measurement, not settled defaults. They are deliberately conservative and
become configurable server defaults only after checkpoint and produce costs are measured.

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

A request above a per-request limit fails with 42201. A registry or subject quota failure uses 42207. An admission queue
above its limit returns 429. Registration yields after each 64 KiB of input and each 64 compatibility comparisons, so
the metadata pump can run between work items. The limits bound work without claiming a wall-clock deadline on every
machine.

Metadata state is held in memory on every node and checkpointed. A thousand 10 KiB schemas add about ten megabytes
before indexes, while ten thousand 100 KiB schemas add about a gigabyte. The byte quota includes original and canonical
bodies so that the second case cannot arise accidentally. Store owners must confirm where values reside and the real
checkpoint cost before the defaults ship.

Registry HTTP requests run on shard 0. Produce checks run on the shard holding the producer connection and use a local
id set. If every shard can read the store, that set comes from store snapshots. Otherwise registration and deletion
publish the set beside replicated topic metadata. The valid set includes active and soft-deleted versions and is
replaced atomically at each store commit position.

### The produce path and batches

An opted-in topic rejects the whole batch when any value fails framing or schema-id validation. Partial acceptance is
outside this proposal because it needs per-message outcomes and retry semantics that avoid duplicating accepted
messages. A batch may contain different valid ids.

The check runs after authorization and before encryption or replication. It validates every message and collects every
error before rejecting the batch. The binary reply carries a new non-retryable `InvalidSchemaId` or `InvalidSchemaFrame`
status as appropriate, and the server log names each offending message position and id without logging payload bytes.
A freshness timeout uses a separate retryable error. After any rejection the partition end offset is unchanged.

#### Framing and gateway decision table

The first five payload bytes are available only when length is at least five. Shorter non-null values fail with
`InvalidSchemaFrame`. Byte 0 must be zero, and bytes 1 through 4 must contain a positive id associated with the bound
subject. Exactly five bytes is valid framing for a format such as an empty Avro record. Protobuf message-index parsing
and payload validation are not part of this check.

A record carrying the Kafka `__value_schema_id` GUID header is rejected as unsupported even if its unprefixed payload
happens to begin with zero and a known id. In a gateway record this header is found under `kafka.h.__value_schema_id`
or in the decoded envelope. Key subjects are not enforced in this release.

| Stored message | Required first-release behavior |
| --- | --- |
| No `kafka.v` | Treat the payload as a native value and apply the five-byte and id checks. Reserved headers have no tombstone meaning. |
| `kafka.v=1`, no envelope or value marker | Validate the payload as a Kafka record value. |
| `kafka.v=1`, `kafka.value=null`, one zero payload byte | Pass as a Kafka tombstone without an id. |
| `kafka.v=1`, `kafka.value=empty`, one zero payload byte | Reject as an empty non-null value. |
| `kafka.v=1`, `kafka.envelope=1` | Decode with the existing record codec, then apply the null, empty, GUID, and framed-value rules to the enclosed value. |
| Unknown mapping or envelope version, malformed marker, or malformed envelope | Reject with `InvalidSchemaFrame`. |

Any producer can imitate `kafka.v`. The convention detects storage format, not producer identity. This does not weaken
an authorization boundary because schema-id validation is not payload validation and a producer with write permission
can already pair a known id with arbitrary bytes. Treating a marked null value as a tombstone is consistent with that
threat model. Topics without a binding never interpret these headers.

### Permissions

The design uses existing `manage_streams`, `manage_topic`, and `poll_messages` authority rather than adding a parallel
registry permission resource.

Binding or unbinding a topic requires `manage_topic`. Registering, deleting, importing, or changing configuration for a
bound subject requires `manage_topic` on every topic bound to that subject. Requiring every binding prevents one topic
manager from changing another topic's contract. A producer using auto-registration therefore needs manage authority,
not merely send authority.

An unbound subject is cluster-managed. Its writes require global `manage_streams`. This includes recursive registration
of a new reference subject that has not been bound. Deployments that do not grant producers cluster-wide management
must pre-register shared references, after which ordinary clients can resolve them through a readable parent.

A subject is readable when the caller can poll at least one bound topic or has global `manage_streams`. A pinned
dependency version is also readable when it is reachable through the reference graph of a readable root version,
including soft-deleted history needed for replay. Direct writes to that dependency still require its own manage
authority.

For `GET /schemas/ids/{id}`, the registry authorizes the id if it occurs in at least one readable subject. A `subject`
query restricts both authorization and the returned association to that subject. The response contains the global
representative schema and its references, but it does not add subject-version pairs the caller cannot read.
`/schemas/ids/{id}/versions` returns only readable pairs and returns 40403 when none remain. Subject and version
listings are filtered the same way.

`referencedby` returns only dependent ids the caller can read. A delete that encounters any dependent the caller cannot
manage fails with 403 instead of hiding that dependent and allowing an unsafe deletion. Reference resolution during
registration requires read access to every pinned dependency through the rules above.

### Format order and serializers

The first release stores and checks Protobuf and Avro, in that order. The first Iggy serializer abstraction lands in
the Rust SDK with Protobuf and Avro implementations. Serializers for the other SDKs remain additive follow-up work.

The external-client compatibility claim is limited to a checked matrix. Java 8.1.1 Protobuf and Avro serializers are
the required initial cases. Python and .NET clients enter the claim only after their versions and equivalent round
trips are pinned in the integration suite. No other client or GUID-header workflow is implied.

After the Protobuf and Avro compatibility tests pass, format work continues immediately with JSON Schema, then Thrift.
Thrift extends the same operations with one additional schema type value.

A brief registry outage need not interrupt a consumer that has already resolved the writer schema. The Iggy client
can reuse the descriptor and pinned imports cached for that registry and id. A loaded Protobuf class is usable when
the client has verified that association. For an unfamiliar id, the class name alone cannot identify the writer
version. The client retries the lookup when the registry is available.

### Validation and later record kinds

A later phase can check payloads against field-level rules written inside schemas. Canonical forms retain unknown
annotations, annotation-only changes version, and the format interface leaves room for a payload check beside
compatibility. Client-side checks avoid decoding bytes but still pay traversal and rule-evaluation cost. Broker-side
checking needs separate measurements and design.

Version records reserve `metadata` and `ruleSet` without accepting behavior that phase 1 cannot execute. Each stored
record also names its kind, allowing later mapping and projection records to sit beside schemas without reinterpreting
schema keys. Those later records need their own identity, compatibility, and permission designs. The reserved kind
field does not presume them.

Hard-deletion rules keep writer schemas available while a topic is bound. This preserves the descriptors needed by a
future payload validator for current enforcement. Unbound historical data still requires the same operational care as
it does for deserialization.

### The web interface

Operators will want to browse subjects, versions, and references. Screens follow as separate work against the API.
Editing compatibility from a screen waits until the API permission rules have shipped.

### Wire, storage, and SDK compatibility

Topic segment, batch, message, and client wire formats do not change. The schema framing lives inside payloads, and an
unbound topic behaves exactly as before. Registry records nevertheless change the replicated metadata storage format
for the whole cluster.

The first release requires a coordinated, one-way storage migration. Operators stop every node on the previous release,
back up the cluster, and start every node on the release containing the registry migration. Mixed old and new server
binaries are not supported for this upgrade. Registry records join the replicated metadata that every node applies
and checkpoints, so a node running the previous release has no way to apply or checkpoint them. Even empty registry
state therefore has to appear on every node at once rather than arriving lazily on first use. The migration adds that
empty state atomically. It does not inspect or rewrite topic messages. Rollback uses the pre-upgrade backup. An old
binary cannot read the migrated state, and restoring the backup after new messages are accepted discards those
messages as part of the documented restore procedure. Development on the temporary store implementation needs no
such migration because it writes no registry records into Iggy metadata.

All nine SDKs, Rust, Node.js/TypeScript, Go, C#, Java, Swift, Python, C++, and PHP, gain the topic option, registry
error mappings, and retry classification. Python, C++, and PHP may wrap Rust implementations, but each exposes and
tests its own API. Serializers remain optional.

### Implementation order

1. Add registry records, revisions, quotas, the format interface, and Protobuf against the generic store interface,
   with a temporary implementation behind it. Include canonical-form golden tests.
2. Add the HTTP protocol surface, permissions, import mode, deletion, and Avro. Run the Java compatibility matrix.
   Once it passes, work on JSON Schema and Thrift can proceed alongside the remaining steps.
3. Add the Rust serializer abstraction and Protobuf and Avro serializers.
4. Add topic binding and produce enforcement, then carry options, error mappings, and shared tests through all nine
   SDKs.
5. Replace the temporary store implementation with the Iggy key-value store behind the same interface, including the
   first storage migration. Additional serializers and web screens follow later.

### Testing

The Java 8.1.1 Protobuf and Avro cases register a schema, send a framed order through the Kafka gateway, and decode it
with an empty consumer cache. A second run disables auto-registration and checks lookup of an existing schema. Simple
schemas exercise auto-registration. Reference cases pre-register dependencies unless the test principal has the
cluster-wide authority required for new unbound subjects.

Framing tests check the bytes for both `[0]` and `[1, 0]` and verify the decoded message type. Reordering the
top-level messages must give the reordered schema a distinct id if accepted. Old records must still decode to
their original types.

The Protobuf round trip includes a separately registered import. After a dependency gains a new version, a fresh
consumer must still decode using the pinned version. Registration must fail when the pin exists but lacks the imported
type. Tests cover a non-default reference subject and both settings of `skip.known.types`. Avro registers the same
dependencies in another order and must preserve the id.

Protocol tests cover content types, encoded slashes, `normalize`, `deleted`, `permanent`, `verbose`, unsupported
fields, every documented error shape, and base URLs containing the route prefix. Strict and semantic subjects register
comment-distinct texts in both orders and verify global-id reuse plus exact subject-version text. Canonicalization
goldens cover comments, import and option order, annotations, unknown options, message indexes, Avro defaults and
logical types, and upgrades that introduce a new canonicalization version.

Deletion tests cover last and shared global ids, subject configuration removal, version-number reuse, active and soft
dependents, and bound-subject refusal. A cold reader must still resolve a soft-deleted order and its soft-deleted
import after an attempted permanent deletion of the import. Permission tests use one id shared by readable and
unreadable subjects and verify filtered lineage without leaking unauthorized pairs.

Produce tests cover mixed valid ids, lengths zero through four, exactly five bytes, bad magic, unknown ids, GUID
headers, native writes with reserved headers, gateway null and empty values, plain and enveloped records, and malformed
mapping metadata. Every rejected batch leaves the partition end offset unchanged. Binding updates race with produce,
and an acknowledged rebind takes effect on every shard.

Store contract tests cover concurrent registration, normalization and compatibility changes, import races, deletion
racing a dependent, crash recovery, and id exhaustion. The deterministic simulator covers revision conflicts, crash
points, freshness waits, and binding publication. Real clusters cover HTTP clients, gateway envelopes, permissions,
storage migration and restore, and produce latency. Benchmarks report local hits, a newly registered id on a lagging
node, a genuinely unknown id, and checkpoint time at each quota boundary.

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

Protecting soft-deleted dependents adds a deletion constraint for clients. To permanently remove a shared type,
an operator must first permanently remove every version that pins it, including soft-deleted history.

A miss on an opted-in produce can add a metadata round trip and wait. Malformed ids can force that freshness check on
every retry. Client caching reduces registry reads but not this produce-path cost.

Every registry HTTP request lands on shard 0. Quotas and cooperative yielding bound work, but registration still
competes with metadata for CPU and every schema body consumes memory and checkpoint space on every node.

Recursive references and strict original texts increase storage beyond one body per canonical schema. The byte quota
therefore limits the registry earlier than a design that stores only canonical forms.

The first storage upgrade is coordinated and one-way. Deployments that require rolling upgrades or in-place rollback
must wait for a later release compatibility design.

## Rationale and alternatives

### Why host the registry inside Iggy

External options include Karapace backed by Kafka and Apicurio backed by a database. Adding log compaction to the
gateway would help Kafka-backed registries, but it would not provide a local produce check, Iggy permission mapping,
or coordinated deletion rules.

Embedding the registry makes those properties available and lets existing clients keep their serializers. The cost is
new metadata state, parser maintenance, shard-0 work, and a storage migration, all recorded under drawbacks.

### Other decisions and their alternatives

| Decision | Alternative | Why not the alternative |
| --- | --- | --- |
| Mirror the subject protocol | An Iggy-only protocol | Existing serializers and registration scripts would need replacement before using Iggy. |
| Carry the id in front of the payload | Carry it in an Iggy user header | The existing Kafka record value already carries the prefix and the gateway preserves it. |
| Separate global canonical identity from version text | One body per subject or one body globally | The first duplicates global ids. The second cannot represent strict subjects. |
| Resolve references from the registry | One flattened payload per registration | Flattening moves work onto every producer and loses shared-schema lineage. |
| Keep registry data in the KV store | An internal compacted topic | Iggy has no compaction, and a private storage engine would duplicate metadata durability. |
| Block hard deletion while bound | Scan retained messages for ids | A full topic scan is unbounded work and still needs coordination with concurrent produce. |
| Reject nonempty rules in phase 1 | Store and ignore them | Successful no-op rules would tell clients that governance or migration behavior exists when it does not. |

### The impact of not doing this

Iggy operators keep attaching a separate registry or agreeing on schemas out of band. Existing serializers can still
work with that external service, but Iggy cannot enforce ids locally or tie schema lifecycle to topic lifecycle.

## Prior art

- Confluent Schema Registry defined the subject and version protocol, compatibility levels, and message framing that
  this proposal mirrors. Public documentation and observable client behavior form the compatibility target. No code or
  text comes from implementations under licenses that the Apache Software Foundation cannot accept.
- Apicurio Registry implements the same protocol beside a native API under the Apache-2.0 license. Its tests cover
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

- Can the store owners confirm each part of the KV contract as the store lands: atomic revision checks, ordered scans, commit-position
  waits, value storage, checkpoint cost, and local shard access?
- What measured registry sizes and produce latencies should replace the starting quota values, and should those
  defaults be global server settings or per-tenant limits when Iggy gains tenant accounting?
- Should later Iggy-specific binary registry commands be added for SDK efficiency? They are not needed for the
  first-release HTTP compatibility target and would add work to every SDK.

The deterministic simulator covers registration and deletion races, crash recovery, freshness waits, and binding
publication. Real infrastructure covers serializer compatibility, HTTP behavior, gateway codecs, storage migration,
permissions, and produce cost. Partial batch acceptance, payload validation, dead-letter handling, bulk migration
tooling, additional naming strategies, and web screens remain outside this proposal and need their own designs.
