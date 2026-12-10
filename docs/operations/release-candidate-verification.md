# Release candidate verification

The [Kafka 4.1 release script](https://github.com/apache/kafka/blob/4.1.0/release/release.py)
prepares signed distributions for candidate verification. Its
[replication test](https://github.com/apache/kafka/blob/4.1.0/tests/kafkatest/tests/core/replication_test.py)
bounces brokers and validates that consumers see all acknowledged records.
Cursus uses an OCI digest for the broker, a packaged Helm chart and separate
SDK distributions. Record the exact artifacts and source revisions before
interpreting results from broker failures or upgrading a cluster.

## Verify the release bundle

Place the cluster chart archive, Java JAR and Python wheel beside a JSON
manifest. Obtain the SHA-256 digests from the candidate build and the broker
digest from the registry. The manifest has this shape, with placeholders
replaced by the candidate's complete digests and commit SHAs.

```json
{
  "schema": 1,
  "broker": "ghcr.io/cursus-io/cursus@sha256:<64 lowercase hex digits>",
  "revisions": {
    "core": "<40 lowercase hex digits>",
    "go": "<40 lowercase hex digits>",
    "java": "<40 lowercase hex digits>",
    "python": "<40 lowercase hex digits>"
  },
  "chart": {"file": "cursus-cluster.tgz", "sha256": "<checksum>"},
  "java": {"file": "cursus-client.jar", "sha256": "<checksum>"},
  "python": {"file": "cursus_sdk-py3-none-any.whl", "sha256": "<checksum>"}
}
```

With Python 3.11 or later, Docker and Helm available, run:

```sh
python3 scripts/verify-release-candidate.py /path/to/release/manifest.json > artifact-evidence.json
```

Archive the manifest with the verification output. Use the candidate digest for
the deployment and coordinated backup/restore check. Install the checked JAR
and wheel for SDK smoke tests and pin the Go SDK to the listed revision.
Run Wire v2, publish and consume, transactions, event replay, and Saga
scenarios against the same broker release. File checksums and the chart render
prove which artifacts were inspected. Deployed integration results and
provenance attestations are separate release evidence.

Kafka 4.1's
[KRaft startup checks](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/server/KafkaRaftServer.scala)
require initialized metadata at the configured path and verify the storage
identity. Cursus stores Raft state and partition logs under one log root.
The coordinated restore test explicitly sets that root to the restored
volume mount and disables new cluster bootstrap. The restore job builds its
candidate with the same Dockerfile used to publish the broker. This path
binding adds no file copy or hash work to the backup and prevents a fresh
initialization from concealing an empty restore.

## Recovery test evidence

Run the [seeded compound fault campaign](../compound-fault-soak.md) from the
same Core revision, with 24 hours of evidence on an isolated Linux runner.
This campaign builds an instrumented image with fault hooks to interrupt a
receiver after a durable append. Keep the candidate's production-digest
deployment and coordinated restore results alongside the campaign journal.
The seed, total duration, fault coverage, final history digest, observed ACK
and ISR recovery percentiles, and per-process recovery work should agree with
the saved logs and counters.

Run the [durable benchmark](../reference/benchmark.md) on production-equivalent
disks with the planned partition count, payload distribution and producer and
consumer concurrency. In the deployed TLS cluster, repeat recovery under
mixed workload and turn off all brokers in one real availability zone.
Record which voters and ISR members are lost, acknowledged-record loss,
client latency percentiles, time to restore quorum and ISR, and recovery
read, write, hash, decode and transfer work. The seeded local fixture and
short benchmark runs cover their respective test environments.
