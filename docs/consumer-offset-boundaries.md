# Consumer offset boundaries during recovery

## Design and checks before changes

[Kafka replication](https://kafka.apache.org/40/design/design/) separates the
committed prefix from a replica's physical end. Kafka 4.0.0
[Partition.fetchOffsetForTimestamp](https://github.com/apache/kafka/blob/4.0.0/core/src/main/scala/kafka/cluster/Partition.scala#L1443-L1485)
selects a boundary by isolation level and can reject latest-offset queries
after election while the high watermark lags.
[ReplicaManager](https://github.com/apache/kafka/blob/4.0.0/core/src/main/scala/kafka/server/ReplicaManager.scala)
handles partition errors. [KIP-98](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=66854913)
distinguishes transaction control records from application deliveries.
[KIP-447](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=103093950)
and Kafka's [OffsetMetadataManager](https://github.com/apache/kafka/blob/4.0.0/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java)
describe and implement stable reads with pending transactional commits.

Adopt explicit unavailability and preserve stable reads. Cursus already has
a Raft committed HWM, local recovery fences, and a single success envelope
for LIST_OFFSETS. Keep local reads and the existing latest = min(HWM, flushed)
contract. A pending decision can further limit read-committed delivery.
Reject the entire range request if any requested partition cannot be read.
This trades temporary availability for avoiding a fabricated empty range.
Never change the durable group position, lower the committed HWM, or add
leader RPCs, segment scans, or recovery transfers to answer a query.

Regression and fault checks:

- Compare a real empty partition with an unavailable nonempty partition.
  Fence before and during sampling, check single and multi-partition requests,
  then recover and retry. Check stream initialization and local metrics too.
- Separate coordinator ownership from replica freshness. Compare a lagging
  local copy with the leader, preserve the committed prefix through election,
  and verify convergence after copying only missing records.
- Scan a commit marker after the last delivery. Expire the closed segment,
  then check the original next offset and the precise range error.
- Restore compacted consumer metadata, transfer coordinator authority and
  restart with disk-backed storage. Check the group position and registration
  epoch. Pending reservations must prevent stable fetch until resolution.
- Account for copied payload bytes, records replayed and index work on
  recovery. Compare healthy lookup time and allocations under identical load.

## Reproduced behavior and fixes

At baseline `d2aa53a`, a reconciliation fence made the legacy
`Partition.OffsetRange()` wrapper discard an error. A nonempty replica at
HWM 1 returned all zeros with success, including in an all-partition result.
Stream initialization could choose zero under the latest policy. A separate
race allowed a fence installed during the storage lookup to escape the
initial readiness check. The controller now uses the error-returning read
and returns `partition_recovery_pending` without storage details. Live
ranges recheck recovery after sampling storage. Offline bootstrap views and
fixed snapshot cuts retain their own boundaries.

The snapshot replay test reproduced a second source of misleading ranges.
The checkpoint and LEO were both 3. Installing an older snapshot staged
HWM 1 before replay completed, and the previous lookup succeeded despite
the durable recovery floor of 3. A live lookup now checks replay state
under the same lock used to capture the HWM and checks again after reading
storage. It returns unavailable until finalization, when latest is 3.
No checkpoint or Raft watermark is rewritten by the lookup.

The sampler previously used three raw getters even when reads were fenced.
It now skips unavailable range gauges and comparisons for that partition,
retaining its identity and the coordinator's known commit. A follower at
LEO 0 cannot apply the leader's HWM 1 until the missing record arrives.
A commit of 1 is above this local HWM and within the leader's range. The
local indication clears after replication and reconciliation. A scrape is
still a set of local observations without a cluster-wide atomic cut.

A committed application record at 0 and a commit marker at 1 leave the
idle group at next offset 1. Scanning the marker advances the connection
cursor to 2. After retention moves the start to 2, a fresh read from 1
correctly fails. The gap in this fixture contains only the marker. An
arbitrary expired interval cannot be classified from offsets alone.

## Local validation

The tests use temporary directories and in-process components. Run the
focused reproductions with:

```sh
go test ./pkg/controller ./pkg/topic ./pkg/observability -count=3 -run 'Test(OffsetBoundary.*|IdleGroupMarkerRetentionBoundary)$'
go test ./pkg/topic -run '^$' -bench '^BenchmarkOffsetBoundaryRead$' -benchmem -cpu 1 -benchtime 600ms -count=5
```

On Windows amd64 with Go 1.25.0, five alternating single-CPU runs of the
in-memory range benchmark gave medians of 464.2 ns on main and 555.7 ns
after adding the checks (+91.5 ns, about 20%). Both allocated 64 bytes
once per operation. The benchmark excludes wire formatting, actual disk
reads, network latency and contention from application traffic. Other local
tests ran concurrently. The broader disk fixtures used a temporary Go
overlay to reduce the free-space threshold from 5% to 0.1% on this host.
The focused repetitions used no configuration overlay.

The transaction-history fixture restored stable offset 100 at registration
epoch 1. Cold index construction processed 9 source records (2,205 payload
bytes), replayed 3 records and wrote 5,345 index bytes. An index hit read
5,345 bytes, checked 2 transaction decisions and read zero source payload
bytes. These counters cover index work, not all physical disk I/O.

In the compacted empty-ISR fixture, the certified recovery restored 3 of 3
replicas. Two replay participants decoded 109 and 64 records (40,852 and
23,906 bytes). Refresh reused all four partitions per broker with zero
additional replay records or decoded bytes. Final prefix verification still
read 41,288, 31,386 and 24,162 bytes across the three brokers. No recovery
algorithm was changed. These are small-fixture measurements, not estimates
of production throughput or network transfer.

## Recovery and compatibility

The changes in [#407](https://github.com/cursus-io/cursus/pull/407) concern
certification and readmission of compacted consumer metadata after loss of
the ISR. [#408](https://github.com/cursus-io/cursus/pull/408) avoids redundant
index and lineage syncs. Neither changes the discarded-error call site.
The recovery tests check the stable next offset and registration epoch
after replay and snapshot restore. No change to retention, reservation
resolution, disk formats, Raft state or the recovery protocol is required.

Roll out broker by broker. Check that clients retry the existing availability
error and dashboards tolerate missing range samples. During an upgrade,
older brokers can still return fabricated zeros. A healthy empty partition
continues to return zeros. Reverting the binary needs no data conversion
and restores the old exposure during recovery. Never use a missing sample
or a zero range alone to move a group position.
