- Feature Name: `schema_registry`
- Start Date: 2026-11-18
- RFC PR: [apache/iggy#0000](https://github.com/apache/iggy/pull/0000)
- Discussion: [apache/iggy#0000](https://github.com/apache/iggy/discussions/0000)
- Iggy Issue: [apache/iggy#2207](https://github.com/apache/iggy/issues/2207)

## Summary

This proposal adds a schema registry to the Iggy server. Producers register Protobuf and Avro schemas under a subject, and the registry checks each new version against that subject’s compatibility rule. Existing serializers can use the Confluent subject and version API on Iggy’s HTTP listener and write the schema id into the message payload. Consumers use that id to retrieve the schema that was used to write the message. A topic owner can bind a topic to a subject so Iggy checks the schema ids in each batch before appending it. Work on JSON Schema and Thrift begins immediately after testing Protobuf and Avro.

## Motivation

Schema registries in the Kafka ecosystem share a common client API. Redpanda and Apicurio both support serializers written for Confluent Schema Registry. The aim is consistent serialization between teams. A producer can publish a new version of an event and a consumer can still identify the schema used to write an earlier one. Teams moving Kafka applications to Iggy should be able to keep their serializers. The compatibility target is the [Confluent Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html) and the [schema id wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format).

Iggy's Kafka gateway accepts those records, but using the gateway as the storage backend for an external registry has limitations. Confluent Schema Registry needs a configuration change to restart, and Apicurio Registry 3 in Kafka-backed mode expects a compacted topic that the gateway does not provide. Hosting the registry in Iggy gives operators one service to run.

For example, a team replaying a year of orders needs the writer schema for each order. A team sharing a Protobuf type across order and invoice events needs to register that definition once and pin the version each event uses.

This RFC assumes familiarity with Iggy and basic messaging concepts such as producers, consumers, and topics. For readers new to schema registries, IBM gives a short introduction, Conduktor describes how teams use them with Kafka, and Confluent shows how to register and update a schema. [IBM overview](https://www.ibm.com/think/topics/schema-registry) · [Conduktor guide](https://www.conduktor.io/glossary/schema-registry-and-schema-management) · [Confluent course](https://developer.confluent.io/courses/schema-registry/manage-schemas/)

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

A subject is a name that owns a line of schema versions. Suppose the Avro `Order` schema is the first version registered under `orders-value` and the registry returns id 42. If the reply is lost, the producer can submit the same request again. It gets 42 back and the subject still has one version.

When the team adds `currency` with a default, the registry accepts the new schema as version 2. If this schema is new to the registry, it gets a new id, say 43. Yesterday's orders still carry 42. Consumers can cache both schemas by id. Another subject that registers the same two schemas gets its own version history and uses the same global ids.

The first release supports the Confluent format that puts the numeric schema id in the payload. Clients configured to put a schema GUID in a Kafka header would need to select payload-prefix mode to use this release.

| Bytes    | Meaning                                                                                                        |
| -------- | -------------------------------------------------------------------------------------------------------------- |
| 0        | The first byte is always zero, and it marks the framing version.                                               |
| 1 to 4   | The next four bytes hold the schema id as a big-endian integer.                                                |
| 5 onward | The remaining bytes hold the encoded message itself. A Protobuf message starts with a list of message indexes. |

A Protobuf file can declare several message types, so a Protobuf payload names which one it encodes. The list of message indexes does that, as variable-length integers, and a single zero byte stands for the first message in the file. Avro payloads carry no such list.

### Registering and reading back

The orders producer registers its first Avro schema with this request.

```text
POST /subjects/orders-value/versions
{ "schemaType": "AVRO", "schema": "{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"}]}" }
```

In this example the response is `{"id":42}`. A consumer reading an order with that id fetches its writer schema with `GET /schemas/ids/42`, even after version 2 becomes the latest version under `orders-value`.

### Compatibility rules

Each subject carries a compatibility rule that states which changes a new version may make. The default rule is `BACKWARD`, which means consumers using the new schema must still read data written with the previous one. Subjects can choose stricter or looser rules, and a global default covers subjects that never choose. A registration that breaks its rule fails with an error that explains which part of the schema broke it, and nothing is stored.

### Enforcement is opt-in per topic

The registry on its own never rejects a message. A topic opts in when its owners bind it to a subject, and from then on the server checks that each message carries a known schema id for that subject before appending the message. Topics that never opt in behave exactly as at present. Checking that a message payload also satisfies field-level validation rules belongs to a later phase, and this proposal only protects a place for it in the design.

## Reference-level explanation

### Integration with the existing server

Verified on `master @ 9aa22b7fa`.

- Master has no key-value store. Replicated metadata is a set of typed state machines for users and streams. One consensus group orders their operations, shard 0 applies them, and every shard reads a local copy.
- Every node tracks the highest metadata operation it has applied. A request can name the operation it needs, and the node holds the request until it has applied that operation or answers with a retryable error. The Rust SDK stamps each request with the highest commit it has seen.
- The HTTP listener runs on shard 0 and accepts bearer credentials only, as a JWT or a personal access token. Its default request limit is 2 MB. A follower relays a control-plane write to the metadata primary.
- The server never inspects a message payload. On produce it walks each message to verify checksums and nothing else, and no message or topic carries a content type or a schema.
- A batch is accepted or rejected as a whole. A rejected request returns a status code with an empty body.
- Topic options form a closed catalog. An option can be marked critical, and a node that does not know a critical option refuses to serve the topic.
- The Kafka gateway is a separate process that reaches Iggy through the Rust SDK. It stores a record value as the message payload byte for byte and the record key in a `kafka.key` user header. A null or empty value becomes a single zero byte with a `kafka.value` header, and a record that does not fit the header limits is stored in an envelope marked by a `kafka.envelope` header.
- The Rust SDK has no payload serializer abstraction. Messages take raw bytes.

### The operations included in this proposal

The registry supports the subject and version operations that existing clients already call, with the same request and response shapes. The operations cover registering a schema under a subject, looking a schema up under a subject, fetching one version or the latest version, listing subjects and versions, fetching a schema by id, and deleting a subject or one version.

The operations also cover reading and writing the compatibility rule for one subject or for the whole registry, and testing a candidate schema against a rule without storing it. Reviewer guidance is requested on which operations belong in the first release, because clients exercise some of them far more often than others.

When a version is soft-deleted, ordinary version listings omit it. A consumer replaying an old order can still fetch its writer schema by id. Registering that soft-deleted schema again under the same subject creates a new version with the same id. Permanent deletion is a separate request after soft deletion. An id shared with another live subject must keep resolving there.

Suppose `orders-value` version 1 imports `payments-types` version 3. While that order version is live, a request to delete the payment version fails with HTTP 422 and registry error code `42206`. An operator can call `GET /subjects/payments-types/versions/3/referencedby` for the ids of the dependent schemas, then `GET /schemas/ids/{id}/versions` for the subjects and versions that use each id. These calls describe references between schemas. Whether retained messages should prevent permanent deletion is a separate question for Iggy. [Protobuf reference example](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/serdes-protobuf.html) · [Schema deletion and recovery](https://docs.confluent.io/platform/current/schema-registry/schema-deletion-guidelines.html)

The implementation derives this behavior from public protocol documentation and from observation of existing client calls. No code or text comes from implementations under licenses that the Apache Software Foundation cannot accept. Reference implementations under the Apache-2.0 license remain available for study where documented behavior leaves a question open.

### How clients reach the registry

The registry routes mount on the existing HTTP listener under one path prefix. Existing clients take a base URL, so a prefix costs them nothing. A follower relays a registry write to the metadata primary the same way it relays other control-plane writes.

Confluent documents HTTP Basic and OAuth as deployment options. Neither is required by the subject and version API or the message framing. Iggy uses its existing bearer authentication and permission checks. For clients configured for HTTP Basic, the registry also accepts an Iggy username and that user's personal access token in the password field over HTTPS. Both forms use the token owner's permissions.

Subject names can contain a slash. The Java Protobuf serializer 8.1.1 sends the subject `common/money.proto` as `common%2Fmoney.proto` in the path. The HTTP router must treat it as one subject. With auto-registration disabled, the serializer still issues POST requests to look up schemas under their subjects. Those lookups require read permission and cannot create a version.

A cold deserializer requests the root schema by id with the subject in the query string. The response includes the reference list. For each import the client can then fetch the pinned subject version with `deleted=true`, so a replay can resolve a soft-deleted dependency. The choice of HTTP or binary commands for Iggy's own serializers remains open.

### Key-value store assumptions

The proposal assumes the generic key-value store the maintainers are designing for Iggy metadata. The registry needs the following operations and guarantees from it. The store owners can use this list to review the contract independently of the registry. A temporary store can exercise the contract in tests while that work proceeds.

| Operation | What the registry needs |
| --- | --- |
| Read by key | The registry can fetch the schema for an id or look up an existing id by fingerprint. |
| Scan a prefix | Listing subjects and listing versions within a subject each need an ordered scan, or a separate index if the store has no such scan. |
| Conditional write | Registration can test several keys, including whether a key is absent, and publish several changes together. Readers see the complete registration once it commits. |
| Durable commit | An acknowledged registration must survive the same failures as the metadata for the topic whose messages carry its id. |
| Read after registration | A node can establish that it has caught up with a completed registration before returning an unknown-id error. |
| Value size | The proposed limit is 1 MB of schema text. The store's value limit, memory use, and checkpoint cost need confirmation. |
| Shard access | The producing shard needs a local view of the ids valid for a bound subject, either from the store or alongside topic metadata. |
| Delete by key | Hard deletion needs a way to remove individual records. A store with logical deletion alone would need to retain tombstones and filter reads. |

#### What a registration commits

A new version links the subject and version number to a global schema id and advances the subject's latest version. If the schema is new to the registry, the same write stores its body under its fingerprint, records the id and fingerprint lookup entries, and advances the id counter. If another subject has already registered that schema, the new version takes the existing id. A retry of an active registration changes nothing.

Consider an administrator who tightens the compatibility rule after a registration has passed its check. The subject can still have the same latest version. To commit, the registry checks that the subject history and the rule it used are still current. If the subject inherited the global rule, that includes checking that the global rule is unchanged and the subject still has no override. The history check also covers deletion of an earlier version used in a transitive comparison. If any input changed, registration reads it again and repeats the comparison.

Registration and deletion both need a conditional write against the referenced version. Registration checks that each dependency is still live and records the dependent version in the same commit. Deletion checks for live dependents and must conflict with a concurrent change to that set. If deletion commits first, registration reports the missing dependency. If registration commits first, deletion reports the new dependent. A store that maintains a separate index for `referencedby` must update it in that commit.

For a new schema, registration checks the fingerprint lookup and the id counter in the same step. If two subjects concurrently register the same new schema, the second writer retries and finds the id the first one assigned. A crash before commit must leave neither a version pointing to a missing body nor a partially published id. If the store cannot provide conditional writes across keys, the store owners and registry authors need to agree on how a registration can meet those guarantees.

#### How schema ids get allocated

New ids increase across the registry, and deletion never frees one for reuse. Importing a schema under an explicit id must check that the id has not already been assigned to a different schema. The same commit leaves the next available id above every id allocated or imported so far.

#### When a read can report an unknown id

A producer registers a schema and immediately sends messages carrying the new id. A consumer on another node may see one of those messages a moment later and ask its local node for that id.

Master already has a wait for this in the metadata plane. Every node tracks the highest metadata operation it has applied, a request can name the operation it needs, and the node holds the request until it has applied that operation or answers with a retryable error. The Rust SDK stamps every request with the highest commit it has seen, and the HTTP listener keeps the same floor per user on each node.

**Question for the store owners: do store writes commit through the metadata group, so that this existing wait covers them, or does the store have its own commit sequence?**

Existing clients can reach the registry and the broker through separate connections. A consumer that looks an id up through a different node, or as a different user, leaves no floor behind. A producer that registers over HTTP and sends on another connection carries no floor either, and that describes every producer behind the Kafka gateway.

If store writes share the metadata commit sequence, both cases can use the same rule. On a miss, the node asks the metadata primary for its commit position, waits until it has applied that position, and looks again before it answers that the id is unknown. The HTTP listener already has this step for linearizable partition reads. An opted-in topic needs the same guarantee on produce. If the wait times out, the result is retryable. If the store has its own sequence, the registry needs an equivalent way to establish freshness against that sequence.

#### How large one schema may be

Most schemas measure a few kilobytes, and generated Protobuf files with many imports inlined can reach far beyond that. The proposed 1 MB limit applies to the schema text. The HTTP request also carries JSON escaping and reference entries and remains subject to the listener's separate request limit.

Metadata state on master is held in memory on every node and written out in full at each checkpoint. A thousand schemas of ten kilobytes add about ten megabytes of schema bodies per node before indexes. Ten thousand schemas of a hundred kilobytes add about a gigabyte per node. The design targets registries in the first range.

The registry keys each schema body by its fingerprint, apart from the small subject, version, and id records. A body never changes once written, so bodies can move to other storage later without touching those records.

**Where does the store keep values, what does a 1 MB value cost at checkpoint time, and what limit should the registry set?**

#### Which shards can read the store

Iggy runs one thread per core, and the threads share nothing. Registry requests over HTTP all land on shard 0. That shard needs a read path to the store. The produce check on an opted-in topic is different. It runs on the shard that holds the producer's connection, for every batch. A known id should be a local memory lookup.

The check needs only the set of schema ids valid for the bound subject, which grows with the number of distinct schemas registered under that subject. If every shard can read the store, the check reads that set from it. If not, the registry keeps the set beside the topic's metadata, which every shard already reads locally.

**Question for the store owners: can every shard read the store, or only the shard that owns it?**

### When two texts count as the same schema

The design compares schemas by meaning rather than by the exact text submitted. A Protobuf schema gains its identity from its compiled descriptor, so moving whitespace or editing a comment does not create a new version. The descriptor keeps messages in the order the file declares them, because the message indexes in the framing depend on that order.

An Avro schema gains its identity from a normalized rendering of its parsed form that keeps default values, logical types, and custom properties. Avro's own Parsing Canonical Form drops all three, and defaults decide compatibility, so it cannot serve as the identity here. A JSON Schema gains its identity from a canonical rendering of its document.

A Thrift schema gains its identity from a canonical rendering of its parsed definitions, since the format defines no canonical form of its own, and field numbers, types, and requiredness all count toward that identity while comments and whitespace do not. The registry stores the original text for human readers, and it stores a fingerprint of the canonical form for comparison.

The fingerprint covers the schema type, the canonical form, and the resolved references as separate fields. A producer can send the same reference entries in a different order and still get the same id. Changing a pin from version 3 to version 4 is a different registration, even if the parent schema text is identical. The compatibility check compares the old parent with its old dependencies to the candidate with its proposed dependencies.

A subject may opt into a strict setting that compares submitted text byte for byte instead. That setting serves teams whose tooling already depends on text identity. Strict comparison is not the default, because a comment-only edit should not force every consumer to fetch a new version. The mirrored protocol makes the opposite choice, with normalization as an opt-in flag, so this default is a deliberate divergence and appears under drawbacks.

Annotation-only changes still create a new version under this rule. Field and message options form part of a compiled descriptor, so a schema that only adds an annotation differs from the schema without it. The distinction matters for the validation phase below, because a tightened annotation must not silently reuse the version that lacked it.

### References between schemas

A schema may name other schemas as dependencies, such as a Protobuf file that imports a shared types file. For a separately registered dependency, the request gives its import name, subject, and version. The registry resolves each supplied pin against schemas already stored, and it rejects the registration with a named error when one is missing. The registry records the exact versions resolved, so the meaning of a stored schema never changes when its dependencies gain new versions later.

For example, suppose `order.proto` imports `common/money.proto` and uses the type `payments.Money`. The producer supplies a reference with `name` set to `common/money.proto`, `subject` set to `payments-types`, and `version` set to 3. At registration the Protobuf handler matches the import path, loads version 3, and resolves `payments.Money` against its descriptors, following that version's own pinned imports as needed. If the reference is missing, version 3 does not exist, or the type does not resolve, registration fails before a version is written. A newer version of `payments-types` has no effect on an order already registered with version 3.

The import path and subject name serve different purposes. A serializer can register the dependency under a subject named after the file, or use a naming strategy that chooses another subject. Iggy follows the supplied pin in both cases. A well-known type such as `google.protobuf.Timestamp` can also arrive without a reference entry. The handler then uses the matching descriptor from its bundled set. An explicit reference is resolved as supplied. A file under `google/protobuf/` that is absent from the bundled set still needs a registered reference.

If two imports both lead to the same pinned `money.proto`, the handler can reuse its descriptor. If they require conflicting definitions of `payments.Money` in the same Protobuf descriptor graph, registration fails and identifies the two paths. Accepting whichever definition the resolver visits first would make decoding depend on traversal order. For Avro, the analogous case is a named record that refers to another named record: both must resolve even if the client lists the outer dependency first.

### Compatibility checking

The registry parses each candidate schema into the model its format defines, and it compares that model with the versions the subject rule covers. A transitive rule compares against every earlier version, and a plain rule compares against the latest one only. The check runs before any storage write, and a failed check leaves the subject unchanged.

Each format needs a parser, a canonical form, and comparison rules of its own. One format interface hides those differences behind operations that parse, fingerprint, list references, and check compatibility. The registry core then handles subjects, versions, ids, and rules once, and each format arrives as one implementation of that interface.

The check runs on shard 0, which also orders metadata, so its cost needs a bound. The schema size limit bounds one submitted file. A small file can still import a large graph, so the resolver needs a budget for the number and total size of distinct dependencies it loads. A transitive rule over a long history still walks every version, and that case appears as a question below.

### The produce path and batches

Producers send messages to Iggy in batches, and the server appends each batch as one unit. An opted-in topic rejects the whole batch when one message carries an unknown schema id. A rejected request on master carries a status code and an empty body, so the reply names the reason and the server log names the position of each offending message.

Partial acceptance would need per-message outcomes and a way to retry the rejected messages without duplicating the ones already appended. Those semantics belong in a separate proposal.

Messages in one batch may carry different schema ids. A producer rolling out a new version mid-batch should not need an early flush for the registry's sake.

The binding is a new topic option. Topic options on master form a closed catalog, so the option needs an entry in the server and in every SDK. The option is marked critical, so a node that does not know it refuses to serve the topic instead of appending unchecked messages. The first release binds a topic to one subject, which matches the default naming strategy of existing clients. Strategies that derive the subject from the record type wait for a later phase.

The check runs on the shard that holds the producer's connection, after authorization and before the batch is encrypted or replicated. For each framed value it checks the zero magic byte, reads the next four bytes as a big-endian id, and looks the id up in the set of ids valid for the bound subject, as described under [Key-value store assumptions](#key-value-store-assumptions). An id the node does not know may belong to a registration the node has not applied yet, so the wait described under reads applies before the batch is refused for good.

Messages written through the Kafka gateway need rules of their own. The gateway stores a record key in a user header, so the check covers the record value and key subjects are not enforced. The gateway distinguishes a null value from an empty value even though it stores both with a one-byte placeholder. On a bound topic a Kafka tombstone passes. An empty, non-null value has no schema id and fails the batch. A native producer's user headers alone cannot establish that a record is a Kafka tombstone. If the gateway carries the original record in an envelope, the check needs access to the enclosed value or must reject the batch. A value marked as using Confluent's GUID header format is outside the first-release framing and cannot pass validation by coincidence if its payload starts with a known id.

### Permissions

The design reuses existing Iggy permissions instead of a registry-only set. Registering a schema and changing a compatibility rule are writes, and both require the same authority as managing the related stream or topic. Reading a schema by id is a read, and consumers need that read wherever polling the described data is already allowed. The exact mapping needs reviewer agreement, because subjects do not map one to one onto topics under every naming scheme. A producer registering an order that imports a payments schema needs read access to that dependency. The same check applies down the chain of imports. Listing dependent schema ids or the subjects that use an id must also respect the caller's read permissions.

### Format order and serializers

The first release stores and checks Protobuf and Avro. Protobuf comes first. Avro comes second, because existing Avro serializers running against the Iggy registry can prove protocol compatibility before any Iggy serializer exists. JSON Schema follows the first release. Comparing two JSON Schemas for compatibility is the largest piece of new work among the formats, and it should not hold the others back.

Client serializers follow the same order. The Rust SDK has no payload serializer abstraction on master, so the first Iggy serializers also introduce one.

Thrift lands last, after the first release. The mirrored protocol defines schema types for Protobuf, JSON Schema, and Avro only, so Thrift extends the same subject and version operations with one additional schema type value. Existing clients never request that value and see no change, while Thrift users gain the same registration, compatibility, and framing behavior through the format interface.

### Validation arrives in a later phase

A later phase can check message payloads against field-level rules written inside the schema, in the style that `buf.validate` annotations already express. That phase stays outside this proposal. Three decisions in this proposal protect a place for it. Canonicalization never strips annotations that the registry does not understand. An annotation-only change creates a new version, as described above. The format interface leaves room for a payload check beside the compatibility check.

Client serializers are the expected first home for those checks, because a producer already holds typed values and pays nothing to re-read them. Broker-side payload checking would make the server decode every message on an opted-in topic, and that cost deserves dedicated measurements and a separate discussion before any commitment.

### Future direction: governance and mappings

The registry is also a stepping point for further enhancements such as governance, validation, and annotations. It could evolve into mappings and projections that let data flow without additional dependencies in Rust. None of that is proposed here. This section records where such data would live, so the first release does not close the door.

Rules and metadata have two homes. Some live inside the schema, in whatever each format already offers. Protobuf has custom options, JSON Schema has its validation keywords and extension keywords, Avro has custom properties, and Thrift has annotations. Others live beside the schema, in the registry. The mirrored protocol already carries that second home, as `metadata` and `ruleSet` fields on a registration and as default and override forms of both on the compatibility configuration.

The first release protects both homes in three ways. Canonical forms keep annotations, as described above. Each version record reserves a place for `metadata` and `ruleSet`, and a registration that carries them is never silently stripped. Each stored record names its kind, so records that are not schemas, such as mappings, can sit beside schemas later.

### Migrating from an existing registry

Messages already in the world carry schema ids assigned by an older registry. A migrating team needs those ids to keep resolving to the same schemas, because stored messages otherwise decode against the wrong definitions. The mirrored protocol covers this case with an import mode that registers a schema under an explicit id and version.

The allocation rules under [Key-value store assumptions](#key-value-store-assumptions) allow those ids to be preserved. Placement of the import endpoint and bulk tooling in the first release remains an open question below.

### The web interface arrives after the API

Operators will want to browse subjects, read each version, and follow links between versions and references. The API defines that lineage data during this work, and screens follow as separate work against the existing web interface. Editing a compatibility rule from a screen counts as an administrative write, and that capability arrives only after the API and its permissions settle.

### Wire, storage, and SDK compatibility

Topics that never opt in see no change on the wire or on disk. The framing lives inside the payload, so the batch and message formats on master stay as they are.

The server gains registry operations, registry records in replicated state, one topic option, and error codes for a rejected batch and for registry failures. New replicated state changes the storage format. Master refuses to boot on data written under a different storage format, so the registry follows the upgrade path of the release that carries it.

Every SDK gains the topic option. Serializers are additive and optional in each SDK.

### Implementation order

The work lands in reviewable steps, one at a time. The first step adds the registry core, the format interface, and Protobuf support against the assumed key-value API, with a temporary store behind it. The second step adds Avro support and compatibility tests that run existing serializers against the registry. The third step adds the first client serializers. The fourth step adds topic opt-in enforcement and carries the work through the remaining SDKs.

JSON Schema and Thrift follow through the same format interface. The temporary store gives way to the real one as it lands.

### Testing

The proposed first-release tests exercise existing Protobuf and Avro serializers against the HTTP registry. For each format, a producer registers a schema and sends a framed order through the Kafka gateway. A consumer with an empty cache fetches the schema by id and decodes the order. A second run with auto-registration disabled checks lookup of an already registered schema.

The Protobuf round trip includes an order with a separately registered import. After a new version of the dependency is published, a fresh consumer must still decode the original order using its pinned dependency. Registration must also fail when the pinned version exists but lacks the imported type. Run the Protobuf case with a non-default reference subject and with both settings of the Java serializer’s `skip.known.types` option. With its default setting, 8.1.1 sends a reference for `money.proto` and omits the bundled `Timestamp`. With the option disabled, it sends pinned references for both. For Avro, registering the same dependencies in another order must preserve the id. Format parsers and compatibility checks need corpora of accepted and rejected schema pairs per format.

The gateway tests send a null tombstone, an empty non-null value, and a batch containing a malformed prefix to a bound topic. After a rejected batch the partition end offset must be unchanged.

Store contract tests cover concurrent registration of the same schema under different subjects, a rule change during a compatibility check, deletion racing registration of a dependent, and recovery after a crash during registration. After recovery, a fresh reader must be able to resolve every acknowledged id. Reviewer guidance on the split between deterministic simulator coverage and running-cluster coverage appears as a question below.

## Drawbacks

The server gains a schema parser and a compatibility checker for every format, and each must stay correct as its format evolves. Protobuf alone carries editions, custom options, and a long tail of descriptor behavior that only shows up in generated files.

Registration becomes a write path that producers depend on before a first message. A slow or unavailable registry delays producers even when target topics are perfectly healthy, and client caching softens that coupling rather than removing it.

Mirroring an existing protocol means living with its awkward corners. Subject naming, soft and hard deletes, and numeric error codes all arrive with behavior that existing clients already depend on, and each allowed divergence becomes a compatibility bug report later. Comparing schemas by meaning by default is one such divergence, chosen on purpose.

On an opted-in topic, a known id costs a local lookup. A miss can add a round trip to the metadata primary and a wait for the producing node to catch up. Produce benchmarks should measure a local hit, a newly registered id arriving at a lagging node, and a genuinely unknown id.

Every registry request over HTTP lands on shard 0, which also orders metadata. Client caching keeps that load small, and a compatibility check on a large schema still runs there.

## Rationale and alternatives

### Why host the registry inside Iggy

A separate registry service would work, and many deployments run one today. That arrangement gives Iggy operators a second system to deploy, secure, upgrade, and keep in step with the broker. Hosting the registry inside the server lets schemas share Iggy storage, permissions, and lifecycle, and a topic can opt into enforcement without a network hop to another service.

The two common registries also do not run cleanly against the Kafka gateway today, as the motivation records.

### Other decisions and their alternatives

| Decision                                  | Alternative                                      | Why not the alternative                                                                                                                                                      |
| ----------------------------------------- | ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Mirror the existing subject protocol      | An Iggy-only protocol                            | Every team with existing serializers, build plugins, and registration scripts replaces that tooling before using Iggy at all. Room remains for Iggy-specific behavior later. |
| Carry the id in front of the payload      | Carry the id in a user header                    | The Kafka gateway stores a record value as the payload byte for byte, so the prefix is what lets Iggy clients and Kafka clients read each other's messages.                  |
| Compare schemas by meaning                | Compare text byte for byte                       | A moved comment creates a new version, and two texts that compile to the same descriptor become different schemas with different ids.                                        |
| Resolve references from the registry      | One flattened payload per registration           | Flattening work moves onto every producer, and shared schemas that teams deliberately factored out disappear.                                                                |
| Keep registry data in the key-value store | An internal topic, as Kafka-based registries use | Those designs rely on compaction, which Iggy does not have.                                                                                                                  |

### The impact of not doing this

Iggy operators keep attaching a separate registry or agreeing on schemas out of band.

## Prior art

- Confluent Schema Registry defined the subject and version protocol, the compatibility levels, and the message framing that this proposal mirrors. Public documentation and observable client behavior form the compatibility target. The Iggy implementation is derived from that public contract.
- Apicurio Registry implements the same protocol beside a native API under the Apache-2.0 license. Its tests cover conflicting Protobuf definitions reached through separate imports and nested Avro references supplied out of dependency order. [Apicurio Protobuf validation tests](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/util-provider/src/test/java/io/apicurio/registry/rules/validity/ProtobufContentValidatorTest.java#L141) · [Avro reference-order test](https://github.com/Apicurio/apicurio-registry/blob/f647876799d49d355b317c82e578c45f5b25ffba/schema-util/avro/src/test/java/io/apicurio/registry/avro/content/canon/AvroContentCanonicalizerTest.java#L45)
- Redpanda ships a registry inside the broker. Operators can register and retrieve schemas as part of the same deployment. [Redpanda Schema Registry](https://docs.redpanda.com/streaming/current/manage/schema-reg/schema-reg-overview/)
- Karapace implements the same protocol as a standalone Apache-2.0 service. It provides evidence for the protocol surface that real clients depend on without any broker features involved.
- The AWS Glue Java SerDe illustrates what happens when a Protobuf import has no registered version attached to it. Given an `order.proto` that imports a team's `money.proto`, versions 1.1.25 and 3.0.1 both emit the import in the schema text. Their reader cannot resolve `money.proto` from that text. Defining `Money` in the same file works, as does importing the bundled Google `Timestamp` type. Glue's registration request has no field that pins an import to another registered version. In Iggy the producer could register `money.proto` once and name its subject and version when registering `order.proto`. [Glue Java SerDe 1.1.25](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/1.1.25/) · [3.0.1](https://repo.maven.apache.org/maven2/software/amazon/glue/schema-registry-serde/3.0.1/) · [AWS registration API](https://docs.aws.amazon.com/glue/latest/webapi/API_RegisterSchemaVersion.html)
- The `buf.validate` annotations and the protovalidate libraries define field-level rules inside Protobuf schemas. Those projects are prior art for the later validation phase only, and nothing in this proposal depends on them.

### Protocol and client references

- [Schema Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html) covers subjects, versions, compatibility checks, response bodies, and errors.
- [Serialization formats and wire framing](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format) describes the schema ID prefix and Protobuf message indexes.
- [Schema Registry client configuration](https://docs.confluent.io/platform/current/schema-registry/sr-client-configs.html) lists client settings for credentials and TLS.
- Confluent documents [HTTP Basic authentication](https://docs.confluent.io/platform/current/security/authentication/http-basic-auth/overview.html#schema-registry) and [OAuth for Schema Registry](https://docs.confluent.io/platform/current/schema-registry/security/oauth-schema-registry.html) separately.

## Unresolved questions

- Which existing serializer workflows must pass for the first release to claim Confluent compatibility? The proposed tests cover registration, lookup, and a round trip through the Kafka gateway. The answer determines which HTTP operations must ship with them.
- Which of the [key-value store assumptions](#key-value-store-assumptions) can the store owners confirm?
- How should a subject name map onto the two Iggy levels of streams and topics? The protocol default derives a subject from a topic name, and Iggy users may expect the stream name inside it.
- Should the import mode and bulk migration tooling land in the first release, or does a store design that allows both later suffice for the earliest migrating teams?
- Do Iggy SDK serializers reach the registry over HTTP, or through new binary commands? HTTP adds nothing to the SDK surface. Binary commands bring the existing read-after-write wait with them, and every SDK must implement them.
- Should the first release store and return `metadata` and `ruleSet` without interpreting them, or refuse a registration that carries them?
- What happens to a hard delete while a topic is bound to the subject and retained messages still carry the id?
- Where can the server reliably distinguish a Kafka tombstone from a native write and inspect the original value of an enveloped record before append?
- What limits should shard 0 apply when a registration brings in many dependencies or a transitive check walks a long version history?
- Which parts of this design can the deterministic simulator cover, such as registration races and crash recovery between storage writes? Which parts need a running cluster and real serializers, such as protocol compatibility and produce-path cost?

Partial batch acceptance, payload validation, dead-letter handling for rejected messages, and the web screens all stay outside this proposal. Each topic can receive a dedicated design after the registry core and its interfaces settle.
