# SDK release compatibility

## Design and acceptance

[Kafka KIP-35](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61320744/KIP-35+-+Retrieving+protocol+version)
and the [Kafka 4.1 API Versions schema](https://github.com/apache/kafka/blob/4.1.0/clients/src/main/resources/common/message/ApiVersionsResponse.json)
distinguish a usable connection from support for a particular operation. Cursus
retains its Wire v2 negotiation and stable command IDs. Test common command
IDs and the actual behavior of each public client against an identified broker.
Use the broker's existing fenced operations for operations with durable identity.

The common contract covers framed requests and responses, normal consumer-group
processing, transactional offsets and writes, event stream replay and version
checks, and instance-bound administrative retries. A failed batch must expose
zero events, and a missing final response may only be retried with the original
decision and producer authority. These checks use the same client API that ships
in the package. Cross-language conformance is separate from language-specific
framework adapters and opt-in runtime capabilities.

For a release candidate, build the Java artifacts and Python wheel and source
distribution, test against a pinned broker revision, and check package identity
and imports independently of the SDK source checkout. Before claiming recovery
performance, measure logical bytes in addition to page and request counts.

## Compatibility scope

| Capability | Go | Java | Python |
| --- | --- | --- | --- |
| Wire v2 command IDs, shared binary fixture, and record format 3 writer | Yes | Yes | Yes |
| Conditional event append using the stream's current version | `Append` | `appendExpected` | `append_expected`, including asyncio |
| Atomic batch append to one stream | `AppendBatch` | `appendBatch` | `append_batch` on the synchronous client |
| Transactional outputs and source offsets within Cursus | Yes | Yes | Yes |
| Instance-bound topic truncation with replayable receipts | Yes | Yes | Yes |
| Portable broker-backed saga checkpoint with JSON object state | Schema 2 | Schema 2 | Schema 2 |
| Durable saga deadline and compensation retry scheduling | Available | Go owns execution | Go owns execution |
| Cooperative consumer runtime | Available | — | — |

Record format 2 remains readable. Java and Python retain the original
single-event `append` API, whose positive version is the next version to
write. The current-version API accepts zero for an empty stream. Client
defaults for acknowledgement, idempotence, and read isolation vary. For
transactional processing, explicitly disable consumer auto-commit, use
read-committed isolation, and commit outputs and the source offsets in
the same broker transaction. Configure downstream idempotence for side
effects beyond that transaction's broker boundary.

The saga readers accept legacy Go, Java, and Python checkpoints. The
schema 2 writers serialize portable state, preserving the saga and command
identities used to suppress duplicate transitions. Upgrade all workers
that can own a given saga before enabling any schema 2 writer on that
stream. Keep runs with Go deadlines or opaque Go state on Go workers.
Java and Python reject those checkpoints before writing any state.

For event-store TLS, Go accepts a configured `ConsumerClient`, Java
accepts the trust PEM through the `CursusEventStore` constructor, and
Python accepts `tls_ca_path`. The transport verifies the broker's
certificate and matches its identity against the address used to connect.

Stage the broker revision containing the registry verifier and fixture
before running either external SDK release workflow. Set the final version
in Java's `gradle.properties` or Python's `src/cursus/__init__.py` on
the release commit. Dispatch the workflow from `main` with that version
and the exact broker commit. Publishing and signing require the repository's
configured Maven Central or PyPI environment.
