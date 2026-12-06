# Uncertain partition commit recovery

## Design and regression contract

Kafka's accepted [KIP-101](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)
requires leader-history evidence instead of treating a stale local watermark as
permission to truncate. Kafka 4.0.0's [ReplicaFetcherThread](https://github.com/apache/kafka/blob/4.0.0/core/src/main/scala/kafka/server/ReplicaFetcherThread.scala)
appends fetched records before advancing its watermark and truncates using the
leader's epoch response. Adopt the preservation rule, while keeping Cursus's push
replication and separate fenced Raft PARTITION_COMMIT command.

Implemented correction: once ISR replication has succeeded and a commit has been
attempted, retain the exact append and partition ownership while retrying that
same idempotent commit. Do not re-append, re-replicate, or roll back to a stale
local HWM on an uncertain commit reply. Recheck the leader/lifecycle fence before
retrying. After the existing five-second FSM allowance, mark reconciliation
pending but keep the partition lane and append ownership while retrying only the
same commit once per second. On shutdown or partition-fence change, preserve the
tail before releasing ownership. Never turn an uncertain reply into a successful
acknowledgement without commit evidence.

This trades availability of only the affected partition lane for retained
history. Retries send metadata commands, not data batches: recovery transfers
zero record bytes and performs no append, decode or hash work. The initial retry
cadence remains 25 ms for five seconds and then falls to one metadata command per
second until Raft recovers, shutdown begins or the partition fence changes. A
confirmed commit advances the local HWM without rewriting retained log bytes.
After a leader/leader-epoch change in the same lifecycle and partition-count
space, authoritative Raft metadata may instead truncate only the uncommitted
local tail. Missing committed bytes still use the existing replica catch-up path.

Cursus differs from Kafka because data is push-replicated before a separate,
fenced Raft PARTITION_COMMIT. It adopts Kafka's epoch proof rule for deciding
whether a retained tail may be truncated, but does not add Kafka's pull fetcher
or epoch file format. Lifecycle or partition-count changes and arbitrary storage
or reconciliation errors remain fail-closed. Tail repair revalidates the exact
typed marker under the partition repair locks, so a newer recovery failure can
never be cleared by an older metadata observation. Missing partition metadata
is a terminal lifecycle fence rather than an indefinitely retryable outage. No
wire or storage format changes are needed.

Before implementation, regressions must demonstrate: an uncertain reply followed
by delayed commit retains the original offset/payload, holds write ownership,
replicates data once and eventually commits even after the five-second allowance;
shutdown and fence change retain bytes and block new writes; a matching
authoritative HWM or a same-lifecycle leader epoch change clears only the typed
uncertain-commit marker; lifecycle/partition-count mismatches and arbitrary
recovery errors remain fenced. Normal accepted commits and permanent replication
rejections keep their existing contracts. Then rerun interrupted mixed-load
recovery with its original zero-error/progress checks and full post-heal identity
checks, recording per-process transfer/read/write/hash/decode work. Large-replica
recovery delay is a separate finding until evidence connects it to this path.

## Avoiding a repeated data sync on partition commit

Kafka 4.1.0 advances a partition's high watermark from verified replica offsets
in [Partition.scala](https://github.com/apache/kafka/blob/4.1.0/core/src/main/scala/kafka/cluster/Partition.scala#L1034-L1085).
Its [replication design](https://kafka.apache.org/41/design/design/#replication)
separates replicated commit from per-write filesystem sync, and KIP-101 uses
leader epochs to avoid truncating committed records on a stale local watermark.
Cursus adopts the separation of commit bookkeeping from redundant storage work.
It retains the existing Raft commit, epoch fences, synchronous append policy,
and local checkpoint publication.

The fast path must have proof that the current data file and content revision
contain a successfully synced batch through the entire written tail, including
the committed offset. Drain pending writes and preserve the normal flush when
that proof is missing or stale. This includes asynchronous writes, reopened or
replaced files, recovery, and sync errors. No recovery format changes are needed.
The expected saving is one active log sync per eligible local FSM apply. Commit
availability still depends on Raft and the configured replication policy.

Regression checks must count the actual data sync calls, including a dirty tail
and a rewritten range, and preserve checkpoint publication. A process-crash
test must compare acknowledged offsets and record bytes after restart and a
leader-epoch change. Check the bytes read during verification and whether the
restarted replica needed any catch-up writes. A healthy restart from an already
complete replica should not require transferring acknowledged records.


## Validation and measured recovery work

The pre-fix deterministic regression fails: after the lost commit response, the
retained end falls from 1 to 0 or write ownership is released. The corrected
tests cover delayed success, changed epoch, shutdown and unresolved timeout.
A real FSM/commit-executor test loses the first Raft reply, retries the commit,
applies the original delayed entry, and checks unchanged retained log bytes.
The full controller package passes with the Linux race detector (359.510 seconds),
covering replication, consumer metadata, transactions and stream paths.
The changed-package static check reports zero issues. Initial corrected
mixed-load windows complete 123, 129 and 107 offset commits without foreground
errors, while exposing the post-heal verification sizing problems below.

Detailed recovery logs distinguish source admission backoff from divergence:
after source stalls are removed, the receiver advances from offset 64 through
3,151 with successful incremental batches. The old generic metadata
wait allowed only 60 seconds per partition. The >32 MiB payload alone takes
over 64 seconds at the configured 512 KiB/s per-source limit, before wire
overhead and outstanding source stalls/backoff. The post-heal check now uses one
shared deadline: 60 seconds for control/backoff plus twice the seeded payload
bytes divided by the default per-source rate. The journal records these inputs.
This corrects test sizing; it does not increase production quotas, relax the
50-second zero-error/progress contract, or skip post-heal content verification.
The full-history reader uses the same byte-sized allowance for the large topic;
its previous 30-second timeout was also below the transfer floor. Inspection of
the two-replica foreground topic now identifies a configured peer instead of
assuming that every topic has three replicas.

A cold-start attempt also exposed a fixture setup race before fault injection:
all three brokers were configured to bootstrap, and one received the initial
Raft entry before its own bootstrap call, then exited with `ErrCantBootstrap`.
The isolated fixture now follows `test/cluster` and enables bootstrap only on
broker 1; the same three-member static voter set and restart volumes are retained.
This does not change production bootstrap error handling or certify concurrent
bootstrap attempts by multiple nodes.

A separate two-node restart failure was not a slow data transfer: a surviving
Raft connection accepted a different broker's response after IP reuse. The
[peer-identity correction](raft-peer-response-identity.md) rejects that evidence
and reconnects. This is distinct from uncertain partition-commit ownership.

The corrected interrupted mixed-load E2E passes in 299.54 seconds. During its
50-second window all 120 produce, consume and offset-commit operations succeed;
there are no empty reads or foreground errors. Small-replica ISR recovery is
observed at 11,418 ms. After healing, full record identities match for 2, 129,
4,097 and 3 records in the four recovery topics, plus all 120 acknowledged live
records on both foreground replicas. The final committed consumer offset also
matches the consumed history. The shared post-heal allowance is 193 seconds for
34,686,641 payload bytes, independently of the unchanged foreground window.

Before oracle readback, the replacement receiver's process-lifetime counters are:

| Stage/unit | First corrected run | With Raft peer-ID checks |
| --- | ---: | ---: |
| Catch-up RPC transfer bytes | 36,154,875 | 36,187,579 |
| Lineage logical read bytes | 419,168,053 | 419,217,167 |
| Lineage logical write bytes | 15,024 | 15,392 |
| Lineage canonical hash bytes | 294,304,115 | 294,329,476 |
| Lineage decoded frames | 35,257 | 35,262 |
| Retained-page logical read bytes | 34,058,462 | 34,083,528 |
| Retained-page decoded frames | 4,099 | 4,103 |

The sweep with Raft peer-ID checks passes in 288.54 seconds: 123 successful
produce/consume/offset commits, zero foreground errors or empty reads, small ISR
recovery at 15,687 ms, and complete post-heal record/offset verification. The two
runs have different successful foreground counts and scheduling; these figures
are recovery-work evidence, not a controlled throughput comparison.

These are stage-specific totals since that receiver restarted, not physical
device I/O or total log-write bytes. They include failed/retried work and startup
recovery. The debug evidence uses legacy recovery protocol 1; the substantial
read/hash amplification is visible and is not a claim of constant-cost recovery.
No cross-process subtraction or sender-plus-receiver network sum is used.
