# Certified consumer-offset empty ISR recovery

## Incident and compatibility baseline

The deployed source revision was `63061f15f93431d14dff490e2ea0d45d5b77de4d`. The inspected upstream main revision was `327b7121fb2b66e7d5a8eaf52f792f4920ef9f7c`. The intervening change moves consumer-history certification scheduling; it leaves the empty ISR proof identity and storage history proof unchanged.

The December 19–20, 2026 incident (KST) had three registered brokers and assigned leaders. Two `__consumer_offsets` partitions had empty ISRs with min ISR 2. Partition 2 had committed HWM 45,608 and local ends 45,608 / 45,601 / 45,608. Partition 3 had committed HWM and local ends 155,916. Independent certified compaction generated different physical retained-prefix digests. An isolated investigation matched the original history of the synchronized replicas; an offset comparison alone does not establish this property.

The initiating restart remains unconfirmed. The incident timeline correlates shared-disk I/O wait, etcd and MySQL latency, and broker restarts. A direct trigger requires the historical pod termination reason (exit code and signal), kubelet liveness events or container runtime logs, the broker's last pre-restart logs, and time-aligned disk and process metrics for December 19–20 KST. Preserve and inspect those sources read-only where retained. The synthetic reproduction establishes why ISR recovery remained unavailable after a restart.
The old decision groups candidates by the retained-prefix digest, which excludes deleted physical records. Distinct layouts therefore fail to produce a quorum even when the original committed history is equivalent. Ordinary topic lineage and retained-prefix recovery remain available through their existing protocol.

## Kafka comparison

- Apache Kafka [KIP-101](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=67634337) and [Kafka 4.2.0 Partition.scala](https://github.com/apache/kafka/blob/4.2.0/core/src/main/scala/kafka/cluster/Partition.scala) use leader epochs and the high watermark as authority for replica divergence and leader changes. Cursus retains replicated leader/lifecycle epochs, known HWM, and fenced catch-up as the corresponding authority. A locally equivalent log end alone cannot authorize a synchronized replica.
- Kafka [design documentation](https://kafka.apache.org/42/design/design/) describes independent log compaction, immutable offsets, and deletion markers. Cursus additionally maintains per-offset SHA-256 removal evidence. The cost of original-history certification includes reading both retained frames and omission evidence. That evidence is required from offset zero through the authoritative commit boundary.
- [KIP-98](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=67642257) describes transaction markers and read-committed visibility. [KIP-848](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217387038/KIP-848%2BThe%2BNext%2BGeneration%2Bof%2Bthe%2BConsumer%2BRebalance%2BProtocol) describes durable consumer group metadata. Cursus uses its existing strict coordinator replay, durable registration epochs, tombstones, offset revisions, transaction decisions and producer fences to establish equivalent reconstructed state. A raw digest of removed records alone cannot establish replay equivalence.

## Recovery decision

For a common replica assignment, the original single-broker full-vector proof remains the fast path.

1. Gather the fixed Raft authority vector for every consumer-offset partition, including definition, assignment, leader and ISR revisions, committed end, and consumer state authority revision.
2. Require the local replica to have all committed ranges and current durable history evidence. For each offset before HWM, hash the retained serialized original record or verify the matching certified omission entry. Stop on missing, malformed, or inconsistent evidence.
3. Replay the fixed committed ranges from the coordinator's detached compatibility baseline, without publishing live group state. Hash reconstructed groups and provenance. Compare normalized raw transaction and producer evidence, using the existing compaction transaction-retirement rules. A candidate with the same original digest and different replay state is contradictory.
4. Revalidate process-local storage generations, transaction visibility, coordinator authority, and Raft metadata. Pin the committed data generations before heartbeat publication, excluding managed destructive writes until replicated authority changes. The local witness has an opaque per-generation identity. Exchange the original-history vector and replay digests with each proof. Require a matching majority of the assignment and at least effective min ISR. Count distinct active broker incarnations. Revalidate the replicated authority at Raft apply; select the first member in assignment order as leader, increment the epoch, and restore the proven ISR. A repeated application is idempotent. A broker re-registering under a new incarnation loses its compacted consumer-offset ISR membership and must establish synchronization again.
5. A lagging broker contributes no vote. The existing compacted-history catch-up protocol supplies committed records and gap evidence. After the receiver verifies that transfer, the new certified readmission command compares the receiver's full original-history and replay witness with a fresh witness from the current in-ISR leader. The receiver must be fully caught up, registered under the current incarnation, and still own the checked local transfer witness. A matching original hash with different required retained state cannot enter ISR through the ordinary catch-up command. A verified transfer is not repeatedly scanned by the catch-up scheduler while its independent replay witness is pending. Any mutation of the authority vector invalidates proofs for the next partition.

If a common original-history vector produces conflicting replay results, or an incarnation presents conflicting witnesses under the same authority, record the contradictory certificates through Raft and hold recovery for that authority. The hold survives leadership changes and snapshot restore. A later replicated authority change requires fresh certification. SHA-256 continuity evidence and quorum agreement assume the broker-owned evidence was generated by the certified cleaner. Coordinated falsification of a majority's original content and omission certificates cannot be reconstructed from hashes alone.

### Distinct replica assignments

Kafka [KIP-966](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/263426970/KIP-966%2BEligible%2BLeader%2BReplicas) and the [Kafka 4.2.0 PartitionChangeBuilder](https://github.com/apache/kafka/blob/4.2.0/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java) maintain partition-local eligible replicas and elect within the partition's own authority. Cursus adopts that partition-local eligibility. Its compacted offsets recovery additionally establishes original-history continuity and strict cross-partition consumer replay because group registration, deletion, offset and transactional records can have historical sources in different partitions.

1. Independently verify the original record hashes and omission evidence, normalized producer/transaction witness, exact committed cut and local generation for each assigned partition. Empty partitions require a matching majority of their own assignment and effective min ISR. A healthy partition's current in-ISR leader is its certified read-only source, following the existing metadata recovery authority. No non-replica contributes a vote. A lagging, damaged or uncommitted empty replica cannot contribute until its local committed cut is verified.
2. Raft commits one partition certificate for the complete metadata vector. It binds the committed ranges, replica assignments, epochs, ISR revisions, broker incarnations, local witness IDs and original-history/raw-witness digests. Only the selected certified source processes may serve detached reads at those exact ends. The source verifies its still-pinned local generation and visibility; the transfer uses the existing authenticated bootstrap manifest/chunk integrity checks and bounded staging owner. The detached reader never installs a replica or authorizes normal replication from an empty ISR.
3. Each recovery voter uses valid assigned local inputs and stages any remaining partition histories from the certified sources. Validate the detached raw transaction witness using the receiving transaction decision view, then run the same strict entire-topic replay, including group tombstones, provenance, reservations and transaction outcomes. The source quorum verifies original history and deletion evidence locally, while the immutable detached export carries the retained records needed for replay. Healthy sources remain subject to the ordinary trusted in-ISR leader assumption.
4. For simultaneously empty partitions, independently count a final replay quorum within every empty partition's assignment. All final quorums must agree on the global original-history vector and strict replay digest. Apply the complete set of empty partition recoveries atomically under Raft validation of the same certificate and authority; incomplete batches make no mutations. After catch-up, group all currently matching source/receiver readmission pairs in a separately validated atomic batch.
5. Any authority change invalidates the certificate and proof publication. Record conflicting same-history raw or replay witnesses through the existing durable quarantine. Remote replicas are never counted on behalf of a requesting broker. Local content pins, source incarnation checks, visibility generation checks, authoritative HWM, and receiver catch-up witness remain mandatory.

This extends recovery to overlapping and disjoint placements without requiring every broker to host every partition. Missing certified sources, unavailable history, incompatible decisions, a changing committed cut, or absent quorum keep recovery deferred. Existing ordinary metadata bootstrap source eligibility is unchanged. The dedicated certified source mode requires the replicated partition certificate, and only serves detached temporary read-only recovery data.

### Clean ownership handoff with remote metadata

Kafka [4.2.0 ConsumerCoordinator](https://github.com/apache/kafka/blob/4.2.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java) retries offset fetches in a loading coordinator until its API timer expires, using bounded backoff. Cursus preserves the loading rejection while the new owner replays committed metadata. Its existing configured SDK request timeout now bounds the complete read-only offset fetch retry sequence, including backoff and assignment cancellation. Membership-fenced writes and transaction staging retain their existing narrower retry contracts.

A remote metadata store can reuse its existing raw prefix across a clean forward leader epoch, including the transition from a certified detached source to an ordinary in-ISR metadata source. The source must authenticate the new request, check the current leader, epoch, lifecycle, authoritative cut and replica/ISR authority, and match the prior source incarnation, storage generation, anchor, partition count and prefix end. The old publication ticket fails the current fence. A rewritten generation, changed partition count or lifecycle, regressed epoch, or source outside the current authorized set requires fresh capture or defers recovery. This reduces repeated full detached reads when unrelated metadata partitions keep the same immutable bytes during a clean handoff.

The process regression issues a read during each clean leader election and retains the existing committed-state comparisons. Explicit loading/redirect responses in the integration client have a bounded 30-second recovery retry budget; ambiguous transport retries and durable membership fences retain their prior rules.

### Activity clocks in legacy checkpoints

A version-2 recovery checkpoint can include the last heartbeat observed by the
broker that took it. Two brokers may cover different checkpoint cuts and still
reconstruct the same committed state. If a group has no committed source in
the replayed suffix, its checkpoint-only `LastActivity` can differ even with
an identical original history, membership and offsets.

For the empty-ISR replay proof only, the coordinator clears that field in a
detached export of each such live group after strict replay. Checkpoint
validation still requires a valid timestamp. The durable checkpoint, live
activity metrics, session timers and recovery state retain the original value.
Groups observed in the replayed suffix and compatibility baselines without
checkpoint cuts keep the existing comparison. The proof still covers
`LastRebalance`, generations, assignments, registration epochs, committed
offsets and revisions, reservations, transaction results and source partitions.
Original-history checks, producer fences, minimum ISR and conflict quarantine
are unchanged.

This changes the digest for checkpoint-only groups. Coordinate the upgrade
across all replicas before attempting empty-ISR recovery. Mixing old and
updated proof producers can still trigger a conflict. An existing quarantine
continues to fence its recorded authority. Require fresh proofs under the
normal replicated authority transition and verify the full ISR and committed
offsets on an isolated copy before resuming producers. Never reset offsets or
clear a quarantine to make proofs agree.

## Work scheduling and telemetry

Local proof generation runs independently of heartbeats. A separate consumer recovery worker handles quorum attempts and Raft application. Ordinary replica proof scheduling has its own bounded worker. Local evidence is cached against the authority and storage generations, with per-authority jittered backoff on failure. Candidate scanning uses detached metadata and does not hold the FSM gates during storage generation capture. Verified history scanning limits logical bytes to 8 MiB/s and pages; semantic replay limits decoded data to 8 MiB/s and 4,000 records/s, with a bounded raw transaction/producer witness inventory. These limits measure logical proof work, not physical block-device I/O.

### Incremental local verification

Kafka's [replication design](https://kafka.apache.org/42/design/design/) and [leader/HWM handling in Partition.scala](https://github.com/apache/kafka/blob/4.2.0/core/src/main/scala/kafka/cluster/Partition.scala) use a stable committed boundary and incremental replica progress. Cursus adopts that boundary for local proof checkpoints. Its additional deletion evidence and coordinator state equivalence require more than replica offset progress. The optimization therefore preserves the original history hash chain and the same strict replay and raw witness digests.

- Each partition caches the validated retained records, visibility, and raw transaction/producer digest against the local storage identity, content generation, committed end, and transaction visibility token. A single retained-page scan supplies both raw witness construction and strict coordinator replay.
- When only the replicated authority changes, construct a new wire proof and witness ID. Retain the local partition results when their tokens and durable history digest still match. The existing disk history checkpoint verifies durability again and hashes only a newly committed suffix. A matching complete replay vector and coordinator baseline generation permit reuse of the composite replay digest.
- When the end advances on the same content generation, read only the newly committed raw range. Resolve transaction visibility for the cached prefix at the new end, because a later commit or abort marker can alter an earlier intent. When any partition cut or the coordinator baseline changes, run the existing strict cross-partition replay over the validated inputs. This retains group deletion, offset revision, transaction and provenance conflict checks.
- Completed raw scans whose cut becomes stale before publication can be retained after rechecking every content generation. Their semantic and visibility-dependent digests are discarded. The next scan revalidates durable history, replays transaction visibility at the new cut and reads the suffix when the decoded cache fits the limit. Over-budget partitions continue to use streaming and require enough stable authority for certification. The proof-bearing peer heartbeat also targets the current Raft leader, including dynamically joined voters absent from the static peer configuration.
- A storage replacement, rewrite, truncate or lower boundary requires a new partition scan. A restart has no process-local cache. Missing or contradictory evidence, changed authority, unresolved local recovery, and failed pin acquisition continue to prevent publication. The same Raft command, proof identity, quorum, and activation checks apply.
- Limit the cache to 32 MiB of accounted decoded data per broker, including allowance for message objects and slice capacity. A partition that exceeds the remaining allowance uses bounded disk streaming. An in-flight refresh can transiently hold the previous cache and its replacement (up to twice the accounted budget). The existing raw witness and coordinator replay also allocate their own working state. Drop the cache after all consumer ISR members recover or recovery authority is unavailable or conflicting. No retained payload is added to the wire, snapshots, metrics, or logs.

Managed storage generations fence cache reuse. Every observed omission companion is additionally bound to its verified checksum under the current disk generation. Warm certification verifies the complete sidecar contents against those hashes, including the checksum trailer, without decoding the retained records again. Missing, unreadable, replaced or corrupted evidence rejects the proof. This includes in-place corruption with the same file size and does not depend on timestamps. The background recovery worker revalidates cached replay inputs and discards queued proofs before its next validation; the liveness heartbeat uses a nonblocking generation/visibility fence. The sidecar reads are bounded and paced, with logical bytes accounted independently. A source export also rechecks its certified local sidecars. Managed storage mutations remain fenced by the publication pin. An already transmitted proof remains eligible until its bounded receipt expires; local checks cannot observe corruption occurring after a valid proof was transmitted until the next verification. Restart after independent storage replacement or offline repair so all content is independently validated again.

Monitor the following Prometheus metrics (per-broker scrapes; quorum metrics on the Raft leader). The exporter starts before distributed startup replay, so proof and recovery metrics remain available while readiness reports initialization or consumer recovery pending:

| Metric | Meaning |
| --- | --- |
| `cursus_consumer_empty_isr_activated` | Durable feature activation applied locally (0 or 1) |
| `cursus_empty_isr_age_seconds` | Time since the current observer first saw an empty ISR |
| `cursus_empty_isr_proofs_required` | Required matching quorum |
| `cursus_empty_isr_proofs_matching` | Largest matching current proof group |
| `cursus_empty_isr_local_offset_lag` | Committed HWM less local LEO, clamped at zero |
| `cursus_empty_isr_last_progress_timestamp_seconds` | Last successful recovery or certified readmission Raft application on the initiating broker |
| `cursus_empty_isr_proof_attempts_total` | Bounded outcome label, including history evidence, stale generation, cancellation, conflicting witnesses and certified publication expiry, authority, visibility, local and disk-generation lock contention |
| `cursus_empty_isr_proof_duration_seconds` | Time distribution for local candidate construction |
| `cursus_consumer_empty_isr_replay_cache_total` | Successfully validated partition reuse, suffix checks, full scans, and complete replay reuse (bounded mode label) |

Existing recovery work counters include retained-frame and history-evidence reads. Log only proof failures and metadata identities, never raw records or authentication credentials. Repeated failures use backoff. `/live` remains a process/HTTP liveness check. `/ready` reflects broker dependencies and published readiness, including recovery. A failed readiness probe must not trigger a container restart by itself.

## Activation and operational procedure

The final protocol introduces recovery capability 6 and snapshot version 20. The new configuration is opt-in (`consumer_empty_isr_recovery_enabled`, CLI `--consumer-empty-isr-recovery`, environment `CONSUMER_EMPTY_ISR_RECOVERY_ENABLED=true`). A mixed-version cluster uses the existing capability-3 empty ISR behavior before activation. Activation requires the configured switch, certified consumer history already activated, an empty offsets ISR with known HWM, known committed boundaries and replica assignments across every offsets partition, and capability 6 and an incarnation-bound configured minimum ISR report for every active registered broker and every current Raft member. Retired non-Raft broker records do not block activation. Once the activation command is committed, old broker registrations are refused and old binaries cannot restore the new snapshot format safely.

The partition-certificate command, distributed recovery/readmission batches and snapshot fields require capability 6. Capabilities 4 and 5 / snapshots 18 and 19 belonged to earlier unmerged implementations; they are outside the supported rolling mix and downgrade targets for the activated capability-6 protocol. Keep the feature disabled during the complete rollout from the deployed capability-3 release. Once enabled and durably activated, retain a capability-6 binary for forward fixes. The broker-owned log, compaction evidence and ordinary replica bootstrap formats are unchanged.

Kafka's [topic configuration for min.insync.replicas](https://kafka.apache.org/42/configuration/topic-configs/#min.insync.replicas) permits a topic override of the broker default and rejects acknowledgements when ISR cannot meet that threshold. Cursus additionally needs the same deterministic recovery quorum on every Raft FSM. Activation collects the configured default from every current registered process and voter, binds each report to its incarnation, and derives the maximum in the replicated application. An explicit replicated topic override retains its existing precedence. The snapshot persists the fallback minimum; a later higher broker registration strengthens it and changes the proof authority. Lower local defaults cannot reduce the replicated minimum. Pre-activation snapshots omit the new optional registration field so capability-3 peers can restore them; an empty-ISR activation attempt refreshes missing reports, and the activation entry carries the complete attestation vector for replay. This avoids divergent decisions and restore failures even if local configuration changes.

### Foreground and background work

For distinct assignments, local witness generation uses a separate lock from full replay and remote staging. A slow remote read cannot occupy the source witness lookup mutex. Each failed local partition has independent bounded exponential backoff and jitter. Retain eligible immutable local scan results across authority refreshes, rechecking the durable digest and generation. A detached store identity, fixed bounds and receiver transaction generation must match before reusing a remote raw witness; the full replay is reused only if all inputs and the coordinator baseline match. Completed distributed results share the local witness and replay decoded slices, retaining one 32 MiB cache budget; old and new inputs may coexist during refresh. The metadata transfer uses separate existing bounded receiver/source admission, with no new serving path on the normal replica channel. When all consumer ISR members are synchronized, the partition certificate worker takes only the in-memory recovery-needed check and releases its decoded proof state.

The periodic in-ISR catch-up scheduler applies the authoritative committed watermark and uses the same committed-data flush barrier as Raft partition commits. The storage implementation drains pending data and publishes checkpoints. It can reuse a synchronous append only when the current file, content revision, complete written tail, and committed boundary match the durable proof. A dirty suffix, replacement, failed storage operation or zero boundary still takes the existing synchronization path.

The certified compaction monitor also backs off unsuccessful full certifications. Kafka's [cleaner configuration](https://kafka.apache.org/42/configuration/broker-configs/#brokerconfigs_log.cleaner.backoff.ms) provides a wait between cleaning attempts and separate I/O and memory budget options. Cursus retains its stricter original-history, group-state, transaction and deletion evidence checks. For configurations polling faster than 30 seconds, a deferred certificate or a completed expensive no-removal certification doubles the previous delay up to 30 seconds, with bounded jitter. Actual reclamation or an inexpensive unchanged/no-eligible-segment check resets the delay. The existing five-minute default remains unchanged. This reduces the frequency of unsuccessful scans during continuous metadata changes at the cost of delaying reclamation after a transient failure. Peak working memory for any individual certificate remains governed by the existing strict replay and compaction state.

Before rollout, run the synthetic regression and package tests below on the intended build, capture a recoverable application-consistent backup of Raft and all broker volumes, and record the existing PVC UIDs, broker incarnations, all HWM/ISR values, group offset revisions and transaction outcomes. Backup operations must use the normal storage and cluster procedures. Increase health-probe tolerance only through separately reviewed infrastructure changes based on measured HTTP latency.

Roll out the image with the feature disabled to all broker/Raft members, preserving their volumes and the existing health checks. Confirm normal liveness and readiness, capabilities, Raft quorum, current leaders/ISRs, and no watermark or consumer state regression. Then configure the switch on all members in a second rolling deployment and confirm every member remains ready. Activation is committed only when a qualifying empty ISR is observed. Observe proof metrics and compare committed state before/after; do not generate an outage in the production cluster.

For rollback before activation, disable the setting and verify the activation gauge is 0 on all brokers and that no activation command or version-20 snapshot exists, then roll back the image while retaining volumes. After activation, disable new empty-ISR proof issuance and keep a version-20-capable binary. Certified readmission remains required and operational for nonempty ISRs so a rolling restart can recover each member before restarting the next. Stop any rolling change if a partition has an empty ISR or cannot rejoin. Existing Raft commands and snapshots must remain readable; use a tested forward repair if the feature needs correction. A previously transmitted proof can remain eligible for proposal during its bounded receipt window. An already admitted Raft entry resolves according to the replicated fences. Verify state after rollback and do not restore an older data snapshot merely to reverse code behavior.

If proofs remain unavailable, inspect the current authoritative HWM and replica log ends, local recovery fences, certified sidecar checksums, replay state and registration generations using isolated copies. Preserve the original volumes and logs. Do not lower min ISR, force leader promotion, reset offsets, or delete volumes to obtain readiness.

For the observed K3s installation, the following inspection commands can be used before and after each separately authorized deployment step:

```sh
k3s kubectl -n cursus-prod get statefulset home-cursus -o wide
k3s kubectl -n cursus-prod get pods home-cursus-0 home-cursus-1 home-cursus-2 -o wide
k3s kubectl -n cursus-prod get pvc -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,STATUS:.status.phase
k3s kubectl -n cursus-prod rollout status statefulset/home-cursus --timeout=10m
```

Confirm the exact deployed image digest, broker capability and durable state with the normal read-only cluster diagnostics. The feature switch should be managed by the existing deployment source of truth. To observe the recovery window, query `max by(topic,partition) (cursus_empty_isr_age_seconds)` and the required/matching proof metrics on the Raft leader. `time() - cursus_empty_isr_last_progress_timestamp_seconds` identifies an extended interval without a recovery application. A missing progress series on a never-recovered partition is expected. Investigate `conflict_quarantine`, `history_evidence`, `committed_coverage`, `strict_replay` and `readmission_history_mismatch` before attempting repair.

## Verification and outstanding release gates

Run from the repository root with Go installed:

```powershell
go test ./pkg/cluster/replication/fsm -run 'TestEmptyISRConsumerHistory|TestConsumerEmptyISR' -count=1 -v
$env:RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE='1'
go test ./pkg/cluster/replication/fsm -run '^TestEmptyISRConsumerHistoryIncidentScale$' -count=1 -v -timeout=15m
go test ./pkg/cluster/replication/fsm -run '^TestConsumerEmptyISRAutomaticQuorumWithRealRaft$' -count=1 -v -timeout=15m
Remove-Item Env:RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE
go test ./pkg/cluster/replication/fsm ./pkg/cluster/replication ./pkg/cluster/controller ./pkg/coordinator ./pkg/disk ./pkg/topic ./pkg/transaction ./pkg/config ./pkg/controller ./pkg/server
```

On the Windows host used for this investigation, the final broad regression command adds `./pkg/metrics` and `-skip 'TestStageConsumerProofSnapshotPreservesRaftState|TestRetainedPageCursorColdSeekValidatesSkippedHistory|TestReplicaRollbackPartialDiskFailureRemainsUnavailable' -count=1 -timeout=12m`. These three tests are the reproduced unchanged-main Windows failures and are exercised separately on Linux.

The incident-scale fixture has three independent on-disk replicas with different retained records and segment boundaries, seven missing logical offsets on one replica, and both real incident watermarks. It closes and reopens every disk/coordinator before proof generation and after recovery. It exercises the existing catch-up request, checked batch, storage append, HWM and certified ISR readmission paths. Both comparison phases inject 5 ms at the same storage method boundaries. The fixture checks original-history and reconstructed state digests across all three replicas, tombstones, committed versus aborted transaction visibility, and an acknowledged synthetic coordinator commit after recovery (offset 46,608). It then reopens all stores and reads the new state, checking that the original committed prefix digest is unchanged.

`TestConsumerEmptyISRAutomaticQuorumWithRealRaft` uses the production ISR manager and three real Raft members with an in-memory Raft transport, actual disk files, and checked catch-up pages. It restarts the lagging Raft member and storage during recovery, re-registers it with a different incarnation, and waits for ISR recovery without client writes. The exact-scale Linux container run passed in 145.94 s including fixture creation and one mid-recovery restart, with 633 injected 20 ms storage delays and maximum observed heartbeat proof preparation of 390.082 microseconds. Both target partitions and the other two offsets partitions recovered 3/3. The subsequently strengthened small-scale test restarted the lagging member twice during recovery, verified each new incarnation and unchanged HWM, and passed in 25.31 s with 151 delayed storage calls and maximum heartbeat proof preparation of 2.823 ms. The Linux blocked-storage test measured maximum heartbeat preparation of 35.438 microseconds and verified a concurrent Raft apply. These are in-process Raft members and simulated data-transfer delivery through the existing source/receiver APIs, with no separately running broker executables or physical block-device latency injection.

Measured local Windows incident-scale fixture including certified readmission (independently reopened files, same 5 ms delay in both phases). The baseline toggles off certified recovery in the same test binary and exercises the historical retained-prefix quorum decision. This isolates the proof-path work on identical synthetic layouts; the timing is not an execution of the deployed historical image.

| Measurement | Legacy first quorum attempt | Certified recovery and reopened verification |
| --- | ---: | ---: |
| Result | unavailable | 3/3 both partitions |
| Elapsed | 0.666 s (one unsuccessful attempt) | 39.823 s |
| Process read transfer | 3,687,748 B | 124,425,278 B |
| Process write transfer | 454 B | 3,631 B |
| Sampled maximum Go heap | 11,155,728 B | 20,808,936 B |
| Sampled maximum RSS/working set | 253,452,288 B | 46,907,392 B |
| Go cumulative allocations | 17,268,256 B | 1,132,826,336 B |
| Delayed storage calls | 4 | 593 |
| Catch-up attempts and logical transfer, partition 2 | no recoverable quorum | 1 / 736 B |
| Catch-up attempts and logical transfer, partition 3 | no recoverable quorum | 1 / 0 B |

Full fixture wall time including file generation and post-recovery commit verification was 196.29 s. The two initial certified voters read 7,813,426 and 7,959,846 bytes of omission evidence respectively. Windows process transfer counters include cached I/O and test activity; logical transfer measures keys, payloads and omission entries and excludes framing. The sampled RSS includes fixture memory and the sequential test order, so its difference cannot establish lower memory usage. The old behavior never reaches successful recovery; its time is a single failed decision, not a completed recovery time. Each result is a single observation, not a statistically controlled benchmark.

The Linux container also ran the exact-scale comparison, including the independent original-prefix expectation calculated from all generated pre-compaction record hashes. Both target partition digests matched those expectations before recovery and after all replicas reopened.

| Linux measurement | Legacy first quorum attempt | Certified recovery and reopened verification |
| --- | ---: | ---: |
| Result | unavailable | 3/3 both partitions |
| Elapsed | 0.082 s | 33.168 s |
| Guest process backing read bytes | 0 B | 0 B |
| Guest process backing write bytes | 0 B | 24,576 B |
| Sampled maximum Go heap | 10,155,024 B | 20,456,160 B |
| Sampled maximum RSS | 259,604,480 B | 43,204,608 B |
| Go cumulative allocations | 16,935,776 B | 1,153,823,736 B |

The complete Linux fixture took 176.91 s. Linux backing-I/O counters come from `/proc/self/io`; zero backing reads reflect cache-resident files and do not indicate zero read work. The same proof and catch-up logical operations remain measured by the logical counters above. Neither run establishes the host physical disk's cold-cache latency. Maximum network heartbeat RTT was not measured; the heartbeat timing is local proof preparation and the independent stalled-storage test verifies Raft progress under a blocked storage call.

### Comparison with incremental verification

The following runs compare the first certified implementation and the incremental implementation with the same independent compaction layouts, HWM vector, 5 ms injected storage delays, catch-up receiver, restarts, and post-recovery full replay. The before executable was compiled before the cache change. Both ran in the same isolated Linux container environment with synthetic data.

| Measurement | First certified implementation | Incremental implementation |
| --- | ---: | ---: |
| Both affected partitions | 3/3 | 3/3 |
| Certified recovery and reopened verification | 33.193 s | 16.429 s |
| Initial two eligible voters' replay records read | 19,094 | 9,547 |
| Initial two eligible voters' decoded replay bytes | 7,299,120 B | 3,649,560 B |
| Delayed storage calls across all three replicas | 593 | 170 |
| Cumulative Go allocation | 1,153,914,008 B | 752,059,568 B |
| Sampled maximum Go heap (all three replicas in one process) | 20,337,592 B | 40,540,888 B |
| Sampled peak RSS | 43,253,760 B | 67,272,704 B |
| Guest process backing read bytes | 0 B | 0 B |
| Guest process backing write bytes | 24,576 B | 24,576 B |
| Catch-up attempts and logical transfer, partition 2 | 1 / 736 B | 1 / 736 B |
| Catch-up attempts and logical transfer, partition 3 | 1 / 0 B | 1 / 0 B |
| Whole fixture, including synthetic log construction and new commit | 173.94 s | 170.16 s |

The recovery phase was 50.5% shorter, initial decoded replay reads halved, and delayed storage calls fell by 71.3%. All three replicas subsequently refreshed the authority with four partition cache hits each and zero additional replay records or decoded bytes. The full replay digest was reused on each refreshed replica. Accounted cache sizes were 5,830,766 B, 3,695,986 B, and 2,706,858 B. Retaining decoded evidence raises the aggregate peak heap and RSS during recovery. The measurements include independent reopened verification and all three simulated brokers in the same Go process. They do not estimate individual broker peak memory or host device read latency.

The Windows test was repeated with the same incident-scale fixture and 5 ms hook and compared with the earlier Windows certified run documented above. These measurements use the Windows process transfer counters, which include cached file reads and test activity.

| Windows measurement | First certified implementation (earlier run) | Incremental implementation |
| --- | ---: | ---: |
| Certified recovery and reopened verification | 39.823 s | 13.281 s |
| Process read transfer | 124,425,278 B | 84,860,166 B |
| Process write transfer | 3,631 B | 4,206 B |
| Go cumulative allocation | 1,132,826,336 B | 743,641,336 B |
| Sampled maximum Go heap | 20,808,936 B | 35,101,952 B |
| Sampled maximum RSS | 46,907,392 B | 65,146,880 B |
| Delayed storage calls | 593 | 170 |
| Complete fixture | 196.29 s | 226.12 s |

Both Windows runs reached 3/3, verified the original committed prefixes, and reopened all three replicas after the new offset commit. Process read transfer fell by 31.8% and recovery time by 66.7%, while process write transfer increased by 575 bytes. Synthetic file construction and other work outside the timed recovery phase made the complete second fixture slower. The paired Linux comparison above and both Windows observations retain their respective timing boundaries.

The same before and after recovery executables also ran `TestConsumerEmptyISRAutomaticQuorumWithRealRaft` at the exact incident HWM vector with the 20 ms storage hook and two lagging broker re-registrations and restarts. Each implementation reached 3/3 on every offsets partition with unchanged committed HWM and no new client writes.

| Measurement | First certified implementation | Incremental implementation |
| --- | ---: | ---: |
| Complete fixture and automatic recovery | 224.75 s | 126.14 s |
| Injected delayed storage calls | 687 | 132 |
| Maximum heartbeat proof preparation | 11.957 ms | 0.214 ms |

This heartbeat measurement covers local proof preparation with actual concurrent Raft and recovery workers. The healthy broker benchmark below measures TCP request round trips separately.

The cache regression cases also compare the incremental proof against a cold strict replay after a one-record append and after a transaction commit marker makes an older intent visible. Each reads one new retained record in the changed partition, reproduces the same original-history vector and replay digest, and verifies full-cache invalidation when healthy or after a damaged restart. A budget-constrained reader falls back to streaming and returns the same raw witness and visible records.

The final Windows regression run exited successfully for the FSM, ISR manager and metrics packages:

```text
go test ./pkg/cluster/replication/fsm ./pkg/cluster/replication ./pkg/metrics -run 'Test(EmptyISRRecovery|BuildEmptyISRRecoveryProofs|SingleCatchupProofCannotRecoverEmptyISR|ISRManager|ConsumerEmptyISRReplayCache)' -count=1 -timeout=5m
```

The targeted FSM tests passed in 52.016 s and the ISR manager tests in 2.041 s. The metrics package compiled with no matching tests. These cases include the ordinary-topic quorum and stale proof safeguards, retry idempotence, the new cache checks, and a verified absence of recovery scan work when the activated consumer-offset partitions return to full ISR. The earlier focused consumer history suite, the incident-scale tests, and the twelve steady-state trials also passed. The current optimization leaves the existing distributed crash/fault release gates in place.

### Healthy steady-state comparison

`TestConsumerISRSteadyStatePerformance` starts three local broker command handlers, actual TCP replication and discovery endpoints, and three real Raft members. The workload uses one ordinary partition with three replicas, min ISR 2, durable partition-local commit receipts, synchronous flush, a 512-byte message, and sequential idempotent `acks=all` publishes (10 warmup, 100 measured). A concurrent worker prepares heartbeat proofs and performs authenticated Wire v2 heartbeat requests over TCP to all three brokers every 20 ms. Each latency sample covers one sender's preparation and three sequential TCP round trips. This exercises steady-state ordinary broker traffic and local heartbeat handling. Consumer-group commit throughput and production network RTT are not measured by this workload.

Both the disk-backed container and a separate tmpfs-backed container were tested twice per implementation. The latter keeps temporary broker files and captured test logs in memory to reduce host storage variability. All eight runs acknowledged every record with the expected offset, retained ISR 3/3, verified each broker's durable receipt and LEO of 110, and verified the leader HWM of 110. The follower HWM was 109 in both builds. The partition-local replication protocol advertises the current HWM on a subsequent request. The initial harness incorrectly required the final follower HWM to equal the acknowledged receipt, even after a wait. The corrected harness checks the durable receipt and LEO on each member and the leader HWM.

| Storage | Build | Trial | Records/s | Heartbeat p50 | Heartbeat p95 | Heartbeat max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Disk-backed | First certified | 1 | 3.48 | 3.180 ms | 4.042 ms | 47.653 ms |
| Disk-backed | Incremental | 2 | 2.33 | 3.052 ms | 3.903 ms | 156.086 ms |
| Disk-backed | First certified | 3 | 2.02 | 3.161 ms | 3.983 ms | 111.204 ms |
| Disk-backed | Incremental | 4 | 1.74 | 3.167 ms | 3.947 ms | 136.790 ms |
| tmpfs | First certified | 1 | 69.81 | 2.788 ms | 25.865 ms | 87.045 ms |
| tmpfs | Incremental | 2 | 71.99 | 2.944 ms | 17.235 ms | 37.955 ms |
| tmpfs | Incremental | 3 | 66.42 | 2.874 ms | 19.677 ms | 54.250 ms |
| tmpfs | First certified | 4 | 66.07 | 2.928 ms | 22.399 ms | 56.160 ms |
| Disk-backed, RAM test log | First certified | 1 | 5.09 | 2.354 ms | 3.268 ms | 19.015 ms |
| Disk-backed, RAM test log | Incremental | 2 | 4.89 | 2.519 ms | 3.292 ms | 20.509 ms |
| Disk-backed, RAM test log | Incremental | 3 | 1.97 | 3.106 ms | 3.917 ms | 48.924 ms |
| Disk-backed, RAM test log | First certified | 4 | 3.44 | 3.045 ms | 3.866 ms | 61.791 ms |

The combined tmpfs rates were approximately 67.9 records/s before and 69.1 records/s after, with overlapping individual runs. The additional four runs moved only test log writes into memory while retaining disk-backed broker storage. Their combined rates were approximately 4.11 and 2.81 records/s. The disk-backed runs varied significantly even within one build and the measured incremental-build throughput was lower overall. All twelve steady-state trials passed the same acknowledgment, receipt, ISR, and heartbeat assertions. The measured rates do not establish production throughput or disk-backed performance non-regression. The new payload cache is unused when there is no recovering consumer partition. All measured TCP heartbeat samples remained under the one-second test deadline.

To reproduce the steady-state test, compile the unchanged first certified implementation and the incremental implementation with the same corrected test file using `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c ./pkg/server -o <test-file>`. In a disposable Linux container, execute `RUN_CONSUMER_ISR_STEADY_PERF=1 /tmp/server.test -test.run=^TestConsumerISRSteadyStatePerformance$ -test.v -test.timeout=3m`. For the controlled-memory comparison add `--tmpfs /tmp:rw,exec,size=1g` and capture the test log inside the container before exporting it. For the disk-backed RAM-log case use `--tmpfs /benchlogs:rw,size=128m` and capture only the test log in that mount. All use `--network none --pull never`, local loopback, and synthetic data.

The certified implementation was still a local working tree change at measurement time. The original recovery test executable was saved before editing the production code. For the corrected steady-state harness, the local evidence directory `artifacts/consumer-isr-incremental` contains `prepare-steady-baseline.py`, the resulting Go overlay for the four previously edited production source files, and both final steady-state test executables. The before steady-state executable was built with `go test -c -overlay steady-baseline-overlay.json ./pkg/server -o <test-file>`. The after executable uses the current source directly. The two earlier unsuccessful steady-state harness runs are preserved separately and excluded from the comparison.

The Linux tests were compiled using the local Go toolchain with `GOOS=linux`, `GOARCH=amd64`, `CGO_ENABLED=0`, and `go test -c ./pkg/cluster/replication/fsm -o <test-file>`. They were executed from a read-only test-binary bind mount in a disposable local `golang:1.25-bookworm` container, using `--network none --pull never`. The test command was `RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE=1 /tmp/fsm.test -test.run=^TestEmptyISRConsumerHistoryIncidentScale$ -test.v -test.timeout=15m`; the automatic Raft case used `^TestConsumerEmptyISRAutomaticQuorumWithRealRaft$`. The tests use only synthetic data and no production storage or network resources.

The initial broad Windows suite passed the FSM, cluster controller, coordinator, transaction, configuration, command controller and server packages. Three existing tests failed under Windows sandbox path casing or memory-mapped file semantics (`TestStageConsumerProofSnapshotPreservesRaftState`, `TestRetainedPageCursorColdSeekValidatesSkippedHistory`, `TestReplicaRollbackPartialDiskFailureRemainsUnavailable`). All three reproduced on unchanged upstream main at `327b7121fb2b66e7d5a8eaf52f792f4920ef9f7c` and passed with the recovery implementation in an isolated Linux container. Linux also passed the stalled-heartbeat and generation-pin tests.

The final broad Windows run with only these three baseline failures excluded passed all 11 selected packages: FSM, replication, cluster controller, coordinator, disk, topic, transaction, config, command controller, server, and metrics (exit code 0). The focused suite includes contradictory witness persistence, stale leader/HWM/assignment/ISR/generation fences, actual different content, missing or corrupted evidence, speculative tail repair, incorrect receiver readmission, broker reincarnation and regular topic recovery. The separately run two-restart and post-activation feature-disable readmission tests passed as well. An additional Linux full-disk run, started as a backup while the long Windows disk suite was pending, was stopped after the Windows full suite passed; only the completed targeted Linux tests are counted as Linux results.

## Actual broker process and storage-call delay verification

The opt-in fixture creates independent synthetic volumes with the original incident cut, independent compaction ranges, seven missing logical offsets on broker 2, and a fresh Raft snapshot carrying the empty ISR. The pre-activation snapshot enables consumer history authority. Recovery activation and every ISR admission must be committed by the actual broker processes. The test does not call a recovery command to restore the ISR or replace files during recovery.

`test/e2e-cluster/consumer_empty_isr_process.py` builds the current Linux broker and fixture test binary, creates unique Docker volumes and an internal network, and uses three independently running brokers. The process-test image includes strace. The tracer delays every eighth `pread64` and `pwrite64` system call by 5 ms and every `fsync` / `fdatasync` by 20 ms. It emits actual syscall delay markers, with string payload tracing disabled. The tracer adds overhead and simulates disk-call latency in the process. It does not change the host block-device configuration or operate on production volumes.

Run the isolated harness from the repository root using:

```text
python test/e2e-cluster/consumer_empty_isr_process.py --artifacts <local-output-dir> --docker-context desktop-linux
```

Omit the context option for the local default Docker engine. The driver and image target Linux AMD64; an ARM64 engine needs AMD64 emulation. The harness preserves the failure fixture for diagnosis and supports `--small` for a smaller synthetic cut and `--keep` to retain successful local test resources. The measured exact-scale run used the same fixture, broker, strace, and network/storage verification commands directly.

The pilot and incident-scale networks both reached ISR 3/3. In the incident-scale run, broker 2 returned HTTP 200 on `/live` and HTTP 503 on `/ready` before each of two SIGKILL/restart cycles. With delays active, all three brokers then reported Ready, agreed on the durable cuts 45,608 and 155,916, and served the original group offsets and transaction results. The deleted groups returned their not-found error. The trace contained thousands of delayed reads and syncs on each broker. The original HWM vector was verified through actual Wire v2 TCP requests before any new client write.

The network client subsequently received an idempotent `acks=all` publish and committed offset 1 for a new group. The agreed cut became 45,608 / 155,920 for the two affected partitions and 1 for the ordinary topic. All three actual processes were then killed and restarted with their original volumes and the same delay injection. The first five-minute verification timed out with two under-replicated partitions. Liveness and Raft continued to make progress, and all partitions reached 3/3 without intervention after that deadline. The subsequent network test passed at exactly the recorded post-write cut. The verification deadline was raised to ten minutes to cover the observed recovery time, keeping the same ISR, HWM, group and transaction assertions. Independent offline reads from the three stopped test stores matched both pre-compaction original-history digests, and every store contained the acknowledged normal message. No operational state was used in the tests.

An additional restart with the committed post-write cut and flush-reuse change exposed a pinned witness whose coordinator visibility stamp changed before certified readmission. That ten-minute test timed out while the committed cuts remained intact. The fix preserves the original storage pin, renews local witness tokens only after independently reproducing the same authority, history and semantic replay identities over the exact same storage generations, and otherwise defers. The focused tests TestConsumerEmptyISRRevalidatesPinnedReplayAfterCoordinatorRecovery and TestConsumerEmptyISRRejectsChangedPinnedReplay passed. After rebuilding the broker with this fix, all three actual processes were restarted against the same synthetic volumes with syscall delays. The complete network verification passed in 214.67 s with all five partitions at ISR 3/3 and the identical committed cut, including the newly committed group and ordinary message. An independent offline verification of all three stopped final stores passed in 2.52 s, matching the original-history digests and the exact acknowledged ordinary payload.
The complete committed Python harness was subsequently executed from a fresh isolated incident-scale fixture after freeing the local Docker engine's exhausted address pool. Fixture construction took 94.58 s. The initial verification reached all five partitions at ISR 3/3 in 132.08 s after the two injected crashes, the new committed write verification passed in 2.93 s, the all-broker restart verification passed in 130.58 s, and the independent offline storage verification passed in 4.98 s. The traced broker calls recorded 10,961 / 5,447 / 5,121 delayed reads and 689 / 901 / 2,213 delayed syncs respectively. The harness cleaned up its unique containers, network, and volumes after success and retained the logs.
The reviewed build then recovered a fresh initial incident-scale fixture in 79.54 s and acknowledged the new write. Its subsequent ten-minute restart attempt timed out with a single matching proof at the Raft leader even though all local ends matched HWM. The stopped-volume check independently matched the full committed post-write history, including the original certified prefixes. The diagnostic broker added bounded publication outcomes and extended the eligible local witness window to the existing heartbeat receipt timeout. On the same volumes it recovered all five partitions in 55.55 s. The measured publication counters showed transient authority, local-lock and disk-generation-lock contention during the successful run.

Certified inputs now remain available across heartbeat publication attempts while within their receipt window. Every attempt still validates the local witness, storage pin and replicated authority. The peer heartbeat interval is independently jittered between 900 and 1,100 ms to avoid repeatedly colliding with periodic replica storage work. The separate leader-liveness heartbeat retains its one-second cadence. The final retry candidate passed two consecutive all-broker delayed SIGKILL/restart cycles in 75.11 s and 51.05 s at exactly the recorded cut. Its strengthened offline verification passed in 2.76 s, matching both original histories, the entire post-write committed histories, and the acknowledged ordinary payload on every volume. The ordinary one-second proof expiry remains intact. The process harness now supplies the recorded cut to the offline verifier as well.
The process test closes the multi-process, syscall-delay, re-registration and network-acknowledgement checks. Dedicated physical block-device fault testing and exhaustive restore/storage-replacement crash interleavings remain release gates. The current local checks reject a changed generation before transmission, managed destructive changes are blocked by the pin, and Raft rejects changed replicated metadata at application. Unexpected out-of-band disk corruption after transmission cannot be re-read deterministically by remote Raft followers.

### Actual healthy broker compaction cost

Three independent broker processes used cloned synthetic volumes taken at the verified post-write cut. Each broker was constrained to one CPU and 1 GiB of container memory. The comparison used 64 KiB log segments, a one-second segment roll and a one-second compaction check interval to expose foreground interference. The normal compaction interval is five minutes. Compaction-enabled variants also enabled the recovery index. The test first waits for full ISR, samples five idle seconds, then runs sequential idempotent ordinary publishes and consumer offset commits (10 warmup and 50 timed operations each) with concurrent authenticated TCP heartbeats to all three brokers. CPU and heap/RSS metrics are summed across the three broker processes; the RSS and heap peaks are sampled sums and need not occur at the same time.

| Measurement | First certified, compaction on | Incremental and flush reuse, compaction on | Incremental and flush reuse, compaction off | Final build with retry backoff, compaction on |
| --- | ---: | ---: | ---: | ---: |
| Idle CPU seconds / five seconds | 4.38 | 3.07 | 2.41 | 1.89 |
| Idle source records scanned | 32,512 | 30,280 | 0 | 30,207 |
| Active window | 39.62 s | 32.29 s | 31.54 s | 29.01 s |
| Active CPU seconds | 51.78 | 31.82 | 25.23 | 19.83 |
| Peak aggregate RSS | 877,539,328 B | 801,710,080 B | 672,206,848 B | 802,693,120 B |
| Peak aggregate Go heap | 1,240,905,528 B | 1,257,662,656 B | 996,779,224 B | 1,196,078,048 B |
| Compaction source records | 238,079 | 192,845 | 0 | 174,398 |
| Compaction source payload bytes | 63,780,006 B | 51,623,942 B | 0 B | 46,699,642 B |
| Records removed | 0 | 0 | 0 | 0 |
| Ordinary publishes/s | 4.04 | 3.68 | 3.89 | 4.01 |
| Consumer offset commits/s | 3.04 | 5.18 | 4.30 | 6.00 |
| TCP heartbeat p95 | 45.43 ms | 27.82 ms | 25.74 ms | 11.16 ms |
| TCP heartbeat maximum | 151.43 ms | 227.13 ms | 109.00 ms | 47.81 ms |

All four runs passed the acknowledgment, full ISR, source-scan and heartbeat assertions. The final build consumed 0.68 aggregate CPU cores during the measured active window versus 1.31 for the first certified build (47.7% lower), with 26.7% fewer source records, 8.5% lower aggregate peak RSS and 3.6% lower aggregate peak Go heap. Ordinary publish throughput was nearly identical, consumer offset commits increased from 3.04 to 6.00 per second, and TCP heartbeat p95 was 75.4% lower. These are single-run observations on the same cloned synthetic cut; the timing variability does not isolate the independent contribution of the backoff. Compaction-enabled processes incurred measurable CPU, memory and source-read work without reclaiming records in the sampled workload. These counters include work in progress and do not establish that a complete certification was retried. The bounded retry delay addresses repeat attempts. Temporary memory of one in-flight certification remains a cost. Compaction throughput and production steady-state RSS at the five-minute cadence require longer, controlled measurements. The recovery cache has a separate per-broker 32 MiB accounting budget and is cleared when the recovery authority no longer needs a proof.

The actual-process performance harness is the opt-in TestConsumerEmptyISRProcessSteadyPerformance in the FSM test binary. Start three disposable brokers on aliases broker-1 through broker-3 on a private Docker network with the above configuration and a copy of the verified synthetic cut. Execute the Linux FSM test binary inside a driver container on that network with CURSUS_PROCESS_STEADY_LABEL=<variant> and CURSUS_PROCESS_COMPACTION_ENABLED=1 (or 0), using -test.run=^TestConsumerEmptyISRProcessSteadyPerformance$ -test.v -test.timeout=12m. No tracing delays are enabled in the steady-state comparison. The first certified and incremental broker executables use the same earlier baseline overlay and direct build described above, respectively.

The reviewed final binary returned consumer_metadata_recovering in the first default-rebalancer repeat and coordinator_error in the second. The second run logged a fenced offsets-partition write at approximately the configured 30-second preferred-leader rebalance interval, followed by a deferred compaction read during replica rollback. Both unsuccessful trials are retained as availability observations and excluded from throughput comparisons. The earlier default-rebalancer trials above completed, but the final build has not established steady-state non-regression across automatic preferred-leader moves.

A second controlled pair used identical cloned volumes and limits, with the preferred-leader rebalancer disabled in both test-only configurations (LEADER_REBALANCE_ENABLED=false) to isolate resource cost without a topology handoff during the timed window. All three runs completed every acknowledgment, consumer commit, heartbeat and ISR assertion. The final binary was compiled from the reviewed source with witness publication retries and heartbeat jitter.

| Measurement | First certified build, compaction on | Review-final build, compaction on | Review-final build, compaction off |
| --- | ---: | ---: | ---: |
| Idle CPU seconds / five seconds | 0.85 | 0.71 | 0.50 |
| Idle source records scanned | 30,080 | 30,080 | 0 |
| Active window | 18.63 s | 15.67 s | 17.95 s |
| Active CPU seconds | 5.68 | 4.25 | 3.31 |
| Average active CPU cores, all brokers | 0.305 | 0.271 | 0.184 |
| Peak aggregate RSS | 798,588,928 B | 754,126,848 B | 653,131,776 B |
| Peak aggregate Go heap | 1,143,503,400 B | 1,084,481,704 B | 1,027,232,256 B |
| Compaction source records | 114,238 | 94,156 | 0 |
| Compaction source payload bytes | 30,596,908 B | 25,230,578 B | 0 B |
| Records removed | 0 | 0 | 0 |
| Ordinary publishes/s | 7.25 | 11.85 | 7.71 |
| Consumer offset commits/s | 8.72 | 8.80 | 8.97 |
| TCP heartbeat p95 | 4.73 ms | 3.84 ms | 2.94 ms |
| TCP heartbeat maximum | 5.65 ms | 5.16 ms | 3.69 ms |

The final active CPU rate was 11% lower, peak aggregate RSS 5.6% lower and aggregate heap 5.2% lower in the controlled pair. With the exact final executable and otherwise identical stable-leader settings, enabling compaction observed 47% higher average active CPU use, 15.5% higher peak RSS, 5.6% higher peak Go heap and 0.89 ms higher heartbeat p95 than disabling it. The identical idle scan volume in the two enabled builds shows the cost of the first in-flight certificate still remains. The measurements are single-run observations, and no records were removed in any of the three windows. The two default-rebalancer errors and the earlier varying disk-backed trials mean that a production-like steady-state availability and throughput soak across preferred-leader changes remains a release gate. The measurement configuration change applies only to these synthetic comparisons.

### Incremental compaction and coordinator handoff

Kafka 4.2's [cleaner](https://github.com/apache/kafka/blob/4.2.0/storage/src/main/java/org/apache/kafka/storage/internals/log/Cleaner.java) builds the deduplication map from the dirty offset and bounds it by available slots. Its [broker configuration](https://kafka.apache.org/42/configuration/broker-configs/) specifies the dedupe buffer and cleaner I/O limits. Cursus adopts bounded incremental scanning. Its offset snapshots, registration epochs, transaction controls, original-history sidecars and cross-partition replay certificate require additional validation before metadata can be removed.

The committed metadata pager limits physical records and decoded bytes per page. It crosses compacted logical holes directly, so a surviving record after a large hole is decoded once instead of being reread in each logical-offset window. The committed HWM and transaction visibility cut remain fixed. The compaction worker retains an estimated 8 MiB maximum of process-local raw-prefix summaries. Each summary is tied to the partition content generation, retained start, validated end and legacy checkpoint cut. A fresh committed replay must reproduce the ordinary raw digest, and the transaction suffix is always independently read through the current cut. The cache may be discarded at any time. A clean no-removal range also survives an append to a different local partition when all source identities, transaction visibility and authority remain identical. The appended partition is invalidated, and any destructive or authority change invalidates the full clean-range inventory. Remote sources and destructive source changes cannot reuse a local prefix, and a failed suffix scan discards its partially updated summary. Strict full and filtered state/provenance equality, the transaction retirement proof, and the checked installation fence still apply.

For ordered complete offset snapshots, the strict compaction replay checks each adjacent revision, nondecreasing partition offsets and preserved keys while retaining only the first and latest snapshot in each group/topic/registration-epoch chain. Initial-offset registrations, legacy/checkpoint baselines, conflicting revisions, timestamp reversal, dropped keys and out-of-order revisions use the original sorted replay. This reduces the candidate memory overhead during certification without changing the ordinary recovery path.

Kafka's [CoordinatorRuntime](https://github.com/apache/kafka/blob/4.2.0/coordinator-common/src/main/java/org/apache/kafka/coordinator/common/runtime/CoordinatorRuntime.java) and [GroupCoordinatorService](https://github.com/apache/kafka/blob/4.2.0/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java) defer coordinator operations until ownership and loading permit them; ownership loss and loading have explicit protocol errors. [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) similarly distinguishes coordinator unavailability and loading. Cursus retains its own routed append and replicated consumer metadata admission. An internal partition-leader fence or stale coordinator origin is surfaced as coordinator availability, so an identity-fenced offset commit can retry the same value. SDK batch retries retain the assignment generation, member and offset vector; stale membership remains fenced. An ambiguous JOIN is distinct from an explicit pre-admission rejection.

Regression checks compare warm suffix certification with a cold proof (including removal fingerprints), invalidate on content-generation changes and raw/committed disagreement, reread transactional intents and controls, and compare compact offset chains with the original sorted validation. The process handoff test elects only existing ISR members while issuing acknowledged commits, checks that membership is retained, the HWM advances, all three replicas rejoin ISR, and the incident-scale committed and transactional offsets remain readable.

#### Further performance and clean-handoff verification

The previous PR head (554a088f3a5ceed367b54b0a8dcbfa3926097dd0) is the baseline for this follow-up. The exact-scale trials use three separate Linux broker processes in disposable Docker volumes cloned from the same recovered synthetic cut, one vCPU and 1 GiB memory per broker, 64 KiB segments, 1 s segment roll and 1 s compaction checks, and identical topic/group names. No production storage or cluster is involved.

With a 10,001-record transaction-free fixture, the controlled certification comparison (the same new page decoder and selector, toggling sorted versus compact offset chains and the raw cache) produced the following:

| Mode | Elapsed | Cumulative allocations | Fresh committed records | Fresh raw records |
| --- | ---: | ---: | ---: | ---: |
| Sorted cold | 254.7 ms | 105.40 MB | 10,001 | 10,001 |
| Compact cold | 251.0 ms | 94.83 MB | 10,001 | 10,001 |
| Compact warm | 131.8 ms | 50.37 MB | 10,001 | 0 |

The warm check preserves the independent raw digest by validating it against the fresh committed replay, with roughly 52% fewer allocation bytes than the sorted cold control. The allocation counter measures cumulative heap allocation. The process trials below measure sampled peak resident memory. A one-record append reads one new raw record and produces the same removal fingerprints as a cold run. In the sparse-page regression with a 100,000-offset committed cut, two surviving committed records and an uncommitted tail record, the old logical-window algorithm decoded 1,565 frames in 782 pages. The physical-record pager decoded three frames in one page and returned only the two committed records. The unrelated-append controller regression also observes zero certificate payload bytes when reusing an unchanged clean partition. Mixed physical sources may require an additional partial committed pass before sorted fallback, now included in the certificate work accounting.

Actual clean handoff reproduced the previous binary's failure at offset 1 in the first round. The broker logged a fenced __consumer_offsets partition 2 append, and the client received coordinator_error. An updated executable using the same client harness acknowledged 24 consecutive commits across three clean leader elections to existing ISR members in 11.97 s. It observed retryable coordinator failures during movement, preserved the same member/generation, advanced the metadata HWM, checked ISR 3/3, and kept both incident groups and their transactional offsets readable. The automatically rebalanced steady trial also completed 50 publishes and 50 commits at 6.89 and 15.64 requests/s, with TCP heartbeat p95 3.81 ms (max 4.84 ms). Earlier baseline default-rebalancer trials failed during handoff.

An exact-scale single trial with 60 s preheat and the automatic rebalancer disabled in both configurations compared identical fixed 50-publish/50-commit workloads. These measurements predate the final unrelated-append clean-cache refinement.

| Metric | Previous head | Incremental certification |
| --- | ---: | ---: |
| Idle aggregate CPU cores (5 s) | 0.289 | 0.225 |
| Workload aggregate CPU cores | 0.407 | 0.409 |
| Workload CPU seconds | 6.75 | 9.72 |
| Peak aggregate RSS | 765.5 MB | 783.0 MB |
| Peak aggregate Go live heap | 1,140.3 MB | 1,086.8 MB |
| Certificate records read | 96,128 | 140,160 |
| Certificate decoded payload bytes | 25.82 MB | 37.66 MB |
| Ordinary publishes/s | 6.56 | 4.83 |
| Consumer commits/s | 14.12 | 8.25 |
| TCP heartbeat p95 / max | 6.31 / 41.79 ms | 6.59 / 9.57 ms |
| Process block I/O write bytes | 11,993,088 | 11,968,512 |
| Process block I/O read bytes | 0 | 0 |

Process I/O came from the three brokers' Linux /proc/1/io after preheat and through the workload and idle sample. Reads were served from cache in this trial. Physical-device read throughput remains unmeasured. The scan was still paced near its configured limit on all three brokers and did not publish a removal in this measurement window. The fixed workload lasted longer in the incremental trial; it also elected a different Raft/group coordinator owner from the control. The new scanner reduces allocation and idle CPU costs. Sustained throughput and peak-RSS improvement on the exact-scale workload remain unverified. Keep the longer soak and physical-device stress tests as rollout gates.

Reproduce the bounded certification checks with:

```sh
go test ./pkg/coordinator -run 'TestConsumerHistory(RawCache|CompactOffsetChains|IncrementalCost)' -count=1 -v
go test ./pkg/controller -run 'TestConsumerHistoryIdle|TestConsumerHistoryControllerPublishesAndRestores|TestCooperativeOffsetAppendFailureClassification' -count=1
go test ./sdk -run 'TestBatchCommit' -count=1
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o broker ./cmd/broker
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go test -c ./pkg/cluster/replication/fsm -o process.test
```

The existing isolated fixture runner stages the original offsets cuts and verifies the restart and offline store state. Against copies of its three recovered volumes, run both executable revisions with the same resource and scan limits and execute the Linux client binary in the private test network:

```sh
CURSUS_PROCESS_STEADY_LABEL=incremental CURSUS_PROCESS_COMPACTION_ENABLED=1 ./process.test -test.run '^TestConsumerEmptyISRProcessSteadyPerformance$' -test.v -test.timeout=4m
CURSUS_PROCESS_LEADER_HANDOFF=1 RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE=1 ./process.test -test.run '^TestConsumerEmptyISRProcessCoordinatorHandoff$' -test.v -test.timeout=4m
```

The local trial artifacts include the exact run scripts (incremental-perf.ps1, incremental-perf-warm.ps1, incremental-perf-small.ps1), process logs, per-broker logs, kernel I/O deltas and the incremental-work.log certification measurements. They use disposable clones of the fixture volumes.

#### Publication write amplification and foreground admission

After sparse paging enabled actual reclamation on the exact-scale fixture, the 60-second-preheat trial observed 992,808,960 Linux block write bytes during the measured interval. The brokers were publishing removals while the fresh group JOIN exhausted its pre-admission retry budget. A long run of empty segments had been repeatedly merging each small history companion into an increasingly large predecessor, copying the already preserved proof and holding publication admission during each merge.

Large history companions now merge only when the successor has at least as many entries as the predecessor. The existing small-merge path is capped at 1,024 entries (40 KiB of digest entries). An advisory size and tail-offset check can defer a highly unbalanced empty boundary without decoding its large predecessor. Deferred boundaries keep their original sidecars intact and are excluded from empty-segment maintenance until eligible. Exact checksum and suffix checks still govern every actual merge and interrupted merge retry, including interruptions from the earlier policy. A present but damaged companion blocks a rewrite or merge. The persisted evidence format and recovery protocol are unchanged.

An ordered sweep advances across a physically unchanged range without acquiring publication admission or rebasing any source. Every actual rewrite and eligible empty-segment deletion still revalidates the original source identities and authority. The publication worker yields at least 100 ms and twice the preceding publication duration between actual publications. This trades faster backlog reclamation for foreground scheduling opportunities. Large empty ranges may retain segment boundaries for subsequent balanced merges.

Regression checks verify that a 10,000-entry predecessor is not repeatedly rewritten for a one-entry suffix, the earlier interrupted unbalanced merge can complete when the suffix matches exactly, malformed companions prevent deletion, and original digests match before and after balanced pruning and process-local reopen. Existing crash-stage, strict replay, mixed-source, transaction, and small-log file reclamation checks pass.

The bounded publication trial used the same three exact-scale volume clones, configuration and 60-second preheat as the unbalanced publication trial. Block write bytes fell from 992,808,960 (trial failed at JOIN) to 44,220,416 (full workload completed). During the initial five-second sample, aggregate CPU seconds fell from 3.27 to 1.64 as certified removal count increased from 512 to 750. The bounded trial's measured workload acknowledged 50 publishes and 50 commits at 2.91 and 3.03 requests/s, with TCP heartbeat p95 5.54 ms and 2,736 removals during the workload. The previous head had no removals in its corresponding measurement window. The remaining foreground latency during real reclamation required further admission handling.

Compaction publication now attempts the same exclusive coordinator lease only when no consumer operation is active. A retryable busy result leaves ordinary admission open. Once the lease is acquired, the existing epoch, storage identity, semantic and installation checks still apply. Actual recovery retains its draining acquisition path and priority over maintenance. Continuous foreground activity can defer maintenance and delay reclamation, but cannot permit an unchecked rewrite. The wire test client retries an explicit coordinator-loading response on its existing healthy connection and handles an actual coordinator redirect separately.

#### Final exact-scale foreground comparison

The final maintenance-admission executable passed the same 60-second-preheat, 50-publish/50-commit trial on cloned exact-scale volumes. It also performed 3,312 certified removals during the workload. The previous head was still scanning and removed zero records during its trial.

| Metric | Previous head | Final maintenance-admission executable |
| --- | ---: | ---: |
| Certificate source records | 96,128 | 3,593 |
| Certificate source payload bytes | 25,823,246 | 982,511 |
| Peak aggregate RSS | 765.5 MB | 752.4 MB |
| Peak aggregate Go live heap | 1,140.3 MB | 1,045.9 MB |
| Workload CPU seconds | 6.75 | 17.01 |
| Workload elapsed seconds | 16.59 | 26.13 |
| Ordinary publishes/s | 6.56 | 4.68 |
| Consumer commits/s | 14.12 | 6.25 |
| TCP heartbeat p95 / max | 6.31 / 41.79 ms | 8.24 / 12.85 ms |
| Records removed | 0 | 3,312 |
| Kernel block write bytes | 11,993,088 | 41,132,032 |
| Kernel block read bytes | 0 | 0 |

The original unbalanced publication run wrote 992,808,960 bytes before its JOIN failure. The final executable reduced that observed write volume by 95.9% while completing the workload and reclamation. Compared with the bounded merger before the foreground-admission refinement, consumer commits/s increased from 3.03 to 6.25 and the workload elapsed time fell from 46.86 s to 26.13 s. The previous head's zero-removal run has a different amount of useful compaction work; sustained normal foreground throughput remains a release gate during a large backlog.

The clean leader-handoff test passed with all 24 acknowledgements over three leader changes (10.50 s). An automatic-rebalancer trial subsequently timed out reading a response to an absolute offset commit. The client may safely retry the identical absolute commit after an ambiguous response only when topic, group, partition, offset, member and generation are complete; older offsets and stale membership are fenced, and equal committed offsets are no-ops. The new JOIN path retains its stricter pre-admission-only retry rule.

The deployment chaos CI additionally reproduced a transient group recovery rejection while staging transaction offsets before the hard-kill decision. Both clients retry SEND_OFFSETS_TO_TXN only for the direct pre-admission coordinator recovery/availability response, preserving the transaction producer, epoch, member, generation and offset vector. The handler returns this rejection while resolving the group epoch or validating ownership, before AddOffsets and its replicated mutation. Staging or synchronization errors after mutation, and ambiguous transport failures, remain terminal to this retry. Scripted SDK and wire-client tests exercise the direct rejection, identical request replay, and refusal of ambiguous post-mutation failures.

## Distributed placement verification

The earlier shared-assignment-only PR revision `96f7b370703c57730c1da07557050e64ba73c6c9` rejects activation when offsets replica sets differ. The regression test intentionally fails on that implementation.

The six-process fixture assigns partitions 0 and 2 to brokers 1–3 and partitions 1 and 3 to brokers 4–6. Non-replica histories are empty. The exact incident cut contains HWM 45,608 and 155,916 with broker 2 seven records behind on partition 2; the independent retained layouts use distinct physical segment boundaries. The disposable private Docker network is disconnected from external networks. The process runner injects 5 ms before every eighth positional read and write plus 20 ms on fsync/fdatasync, and crashes the lagging broker twice while liveness remains successful and readiness rejects admission.

| Measurement | Initial distributed implementation | Partition-cache and batch implementation |
| --- | ---: | ---: |
| Initial full-ISR recovery, client verification | 382.08 s | 376.62 s |
| All-broker restart, client verification | 330.16 s | Initial revision's post-recovery read failure prompted a handoff fix |
| Independent offline HWM/original-history comparison | Passed | Initial committed cut passed before the handoff trial |

The initial distributed implementation completed the exact-cut initial and write phases, recovered after restarting every process, and verified the group offsets, deleted groups, committed/aborted transaction outcomes, acknowledged ordinary record and all assigned original-history digests from stopped volumes. The optimized implementation's initial wall-clock recovery including the before-recovery metrics sample was 384.563 s; the single-run timings do not establish a material elapsed-time reduction. It performed 592 local witness reuses, 19 local replay input reuses, five full local replay input scans, 12 remote input reuses, 25 full remote input scans, and two full replay digest reuses. The leader recorded four partition certificate applications and one atomic empty-ISR batch.

In the sampled initial recovery interval across six broker processes, the Linux kernel reported 64,892,928 block write bytes and 290,816 block read bytes (the remaining reads were cached); metadata transfer counted 28,228,954 bytes and detached reads counted 83,929,056 logical bytes. The sum of per-process lifetime high-water RSS was 1,237,900 KiB. Process CPU counters accounted for approximately 945.69 aggregate CPU seconds; the earliest metric sample of the freshly restarted lagging broker was missing. Metadata RPCs recorded two retries. These measurements distinguish logical transfer/read work, resident memory high-water marks and kernel block I/O; physical-device latency and cold-cache throughput remain unmeasured. The prototype did not capture these resource metrics, so they are absolute measurements rather than a before/after resource ratio.

An automatic coordinator move after the optimized initial recovery caused a read-only transactional offset fetch to exhaust the former five-attempt retry limit. The follow-up source continuity and SDK deadline changes were regression-tested. On the preserved exact-cut volumes, six newly started broker processes with the same syscall injection completed the subsequent initial read and write verification in 348.74 s. A controlled consumer handoff must be distinguished from a concurrent producer prefill and an additional automatic preferred election: under the injected disk delay, the prefill encountered transport timeouts and an internal error (every assigned ordinary replica later reported HWM and LEO 20), and the explicit consumer loading retry could still expire while another authority change occurred. The isolated clean-election check therefore uses existing acknowledged ordinary records, suppresses the competing automatic preferred mover, and measures normal owner movement separately. These stressed observations are availability limits; the retry deadline and committed-cut fences continue to apply. On the same retained six-volume fixture, disabling the competing preferred mover and syscall injection for the controlled handoff preserved the same group membership and generation across three elections. The round durations were 3.35 s, 2.71 s and 2.37 s; the test acknowledged 24 offset updates in 11.55 s including setup and verification. The resulting authoritative cut was offsets partition 2 at 45,640, partition 3 at 155,920 and orders at 25. The controlled test reuses the ordinary records already present in the committed log, avoiding unrelated producer pressure during owner movement. Restarting all six processes after those acknowledgements recovered all assigned replicas to ISR 3/3 in 67.54 s and preserved that authoritative cut. The stopped-volume storage check also verified identical original and final committed digests across each partition's assigned replicas, the original transaction decisions and tombstones, and the payload, producer identity and sequence of all 25 acknowledged ordinary records.

Reproduce the distributed process and shared-assignment steady comparisons from the repository root:

```powershell
python test/e2e-cluster/consumer_empty_isr_process.py --docker-context desktop-linux --distributed --artifacts <isolated-results>
python test/e2e-cluster/consumer_empty_isr_process.py --docker-context desktop-linux --steady-label before --steady-allow-quiet-compaction --broker-binary <previous-linux-broker> --artifacts <baseline-results>
python test/e2e-cluster/consumer_empty_isr_process.py --docker-context desktop-linux --steady-label after --steady-allow-quiet-compaction --broker-binary <current-linux-broker> --artifacts <current-results>
go test ./pkg/cluster/replication/fsm -run 'TestConsumerDistributed|TestMetadataBootstrapCleanLeaderHandoff' -count=1
go test ./sdk -run 'TestFetchOffset(RetriesCoordinatorLoading|LoadingRetryHonors)' -count=1
```

The steady runner uses identical shared RF3 placements, exact-scale synthetic data, one vCPU and 1 GiB per broker, the same current test client, compaction enabled, a 60-second preheat, and 50 measured publishes plus 50 measured commits. The process logs and measurement JSON files record the recovery and steady phases independently. The quiet-window option permits a healthy steady trial to report zero certification or reclamation work. Omit it for a compaction-load trial that must observe actual work. The earlier unmerged shared-assignment code cannot provide a completed disjoint-recovery resource baseline. The ordinary Windows rollback test `TestReplicaRollbackPartialDiskFailureRemainsUnavailable` also reproduced its existing open-file deletion failure on the earlier PR revision and the updated source; it is distinct from the distributed consumer proof tests.

## Merge-review follow-up

Regression tests now exercise the previously successful invalid paths. The Raft test applies the same activation, certificate and recovery batch on distinct local defaults (including a restored legacy snapshot with no capability reports), and restores a live certificate with a different local default. A higher registration invalidates the previous authority without reducing the quorum on a later lower registration. The storage regression removes or corrupts a sidecar after the local original-history/replay cache was populated, including a changed body with a recomputed checksum, and rejects both publication and subsequent proof creation without restarting the process. The distinct-assignment local witness path is covered separately. The activation report also rejects a registration changed between preparation and application.

A CPU/allocation profile of eight iterations of the fixed 10,001-record certification workload identified duplicate JSON object decoding as the largest cumulative decoder allocation. Broker-generated metadata starts with an integer version field. A narrowly validated fast path now obtains that version without the preliminary object-map allocation while retaining strict field, trailing-input and semantic validation. Legacy, escaped, reordered, duplicate-version and noncanonical version representations retain the existing object decode. Tests cover conflicting duplicate/case-variant keys, malformed/trailing and unknown records.

| Identical eight-iteration profile | Before | After |
| --- | ---: | ---: |
| Sampled cumulative CPU | 9.61 s | 5.40 s |
| Profiled allocated space | 2,103.94 MiB | 1,558.38 MiB |
| Warm certification allocation per iteration (approx.) | 50.36 MB | 35.71 MB |
| Warm raw records decoded | 0 | 0 |

The profile includes fixture and test overhead and uses wall-clock samples from one Windows host; it does not imply an identical improvement in the whole broker or physical-device throughput. Full sidecar verification adds logical evidence reads during recovery, while the healthy compaction path does not execute recovery proofs. The actual post-change recovery and steady-state measurements are reported separately in the pull request. A six-process trial with the first evidence-revalidation implementation recovered the exact cut in 432.61 seconds, but reported 3.32 GB of process read transfers and 849 repeated local partition witness refreshes. That exposed redundant sidecar validation after the Raft partition certificate was already durable. A matching sealed partition-only witness now stops reissuing votes under the same committed cut. The authority, visibility and generation still have to match, and the actual certified export and final replay vote independently verify evidence. A regression confirms three subsequent witness rounds perform zero additional evidence reads and the checked publication rejects a missing companion. The certificate-reuse counter records this skipped work. The exact 45,608/155,916-offset fixture passed with 3/3 ISR, including a new offset and independent storage reopen. The exact-cut in-memory real Raft/ISR manager fault test passed with two lagging-process restarts, 148 injected delayed storage calls, and maximum heartbeat proof preparation of 1.0943 ms. The fixture test observed 27.61 seconds in its certified recovery phase and 234.62 MB of Windows process read transfers, which include the new evidence verification.

Reproduce the new targeted regressions and CPU profile:

```powershell
go test ./pkg/cluster/replication/fsm ./pkg/disk -run 'TestConsumerRecoveryMinimum|TestConsumerEmptyISRRejectsDamagedWarmEvidence|TestConsumerHistoryContinuityAcrossReopen' -count=1 -v
go test ./pkg/coordinator -run '^(TestCanonicalConsumerMetadataVersionPreservesStrictDecoding|TestConsumerHistoryIncrementalCost)$' -count=8 -cpuprofile cpu.pprof -memprofile mem.pprof -v
go tool pprof -top cpu.pprof
go tool pprof -top -alloc_space mem.pprof
```

## Sustained compaction and leader movement

The short quiet-window benchmark accidentally set the general log cleanup
interval instead of the consumer history compaction interval. It measured
foreground operations and recorded zero actual cleaning work. The process
runner now sets `log_compaction_check_interval_ms: 1000` explicitly. Its
sustained mode requires successful certification and physical record removal
during concurrent ordinary publishes and membership-fenced consumer commits.
It uses four independent idempotent writers on one replicated partition and
two consumer groups targeting different offsets partitions. Clean elections
target existing ISR members every 30 seconds, including the ordinary partition.
The existing automatic preferred elections remain enabled. The sustained
driver validates the Raft owner's actual changed-leader result and new epoch,
then waits for the observing broker to apply that epoch without a committed
HWM regression. The fixed 30-second schedule continues even when follower
observation takes several polling intervals.

### Design comparison

[Kafka's compaction design](https://kafka.apache.org/42/design/design/#log-compaction)
and the [4.1.0 LogCleanerManager](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogCleanerManager.java)
select independent dirty partitions, track work in progress, and use a
cleanable-ratio threshold. Its [4.1.0 LogCleaner](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogCleaner.java)
has a shared I/O throttler and supports pausing cleaning for one partition.
Cursus adopts the separation of maintenance from foreground partition
operations. Cursus must still certify the entire committed consumer history
vector because historical group and transaction records may cross partition
boundaries. It holds the full authority fence only for checked publication,
and defers maintenance while newly owned consumer metadata is recovering.
Every individual scan page and sync now needs only its own partition read view.
The captured vector, durable identities, committed/filtered replay comparison,
and final installation checks remain mandatory.

A successful data sync already covers the file, content revision and complete
written tail. The existing in-memory durability proof is reusable for
checkpoint, periodic data sync and ACK flush requests when those values still
match. A new async suffix, replacement, rotation, or write failure invalidates
that reuse. Index sync, dirty-data sync and explicit recovery flush behavior
remain in the normal paths. This changes neither the durable format nor the
recovery capability.

The periodic index sync has a separate proof keyed by the exact index file,
content generation and written byte count. A new index, changed bytes,
buffered suffix or failed sync requires its own durability boundary. A
background lineage check can reuse the exact data proof and still validates
the lineage sidecar and generation. Explicit lineage proofs perform a fresh
data sync. The periodic loop avoids scheduling lineage work for missing or
suppressed builders, which cannot initialize in the background. ACK proof
reuse is opportunistic: if the metadata or I/O mutex is busy, the flush
processor takes the ordinary data sync path without waiting on the extra
proof lock. Focused regressions reproduce unconditional idle index syncs,
duplicate background lineage syncs and a blocked commit flush before these
changes.


A pre-append leader or recovery rejection now carries an explicit retryable
routing or availability code and the nonacceptance outcome. For a post-append
leader fence, only the ordinary idempotent request with a verifiably newer
leader epoch in the same topic instance, lifecycle and partition count can
receive a retryable unknown-outcome response. Producer and transaction fencing,
unverified lifecycle changes and non-idempotent requests retain their
existing protection. The new leader must verify the same producer sequence and
commit boundary. A remote commit rejection can arrive before the local Raft
FSM applies the new leader epoch. The request observes that transition with
bounded, backed-off metadata reads under the existing request deadline. It
only returns a retryable unknown outcome after observing the newer epoch and
the original topic instance and lifecycle. A conflicting epoch or lifecycle
change remains terminal. Consumer group heartbeats can retry explicit
coordinator loading under the original membership fence.

### Reproduction

```powershell
python test/e2e-cluster/consumer_empty_isr_process.py --docker-context desktop-linux --steady-label before --soak-seconds 360 --broker-binary <prior-linux-broker> --artifacts <before>
python test/e2e-cluster/consumer_empty_isr_process.py --docker-context desktop-linux --steady-label after --soak-seconds 360 --broker-binary <current-linux-broker> --artifacts <after>
go test ./pkg/controller ./pkg/disk ./pkg/topic -run 'TestConsumerHistory|TestCleanupCheckpoint|TestPeriodicSync|TestFlushCommittedData|TestPartition_FlushOnAck|TestRetryablePublishHandoff' -count=1
```

The short steady mode holds the routing topology fixed. Both binaries use
the same topic and group name, and the ordinary publisher connects directly
to a fully in-sync partition led by the Raft leader. A clean election
establishes that path if needed, and the driver checks that the same leader
still owns the partition at the end. Automatic preferred leader movement
is disabled for this stationary control only. Sustained mode continues to
exercise both automatic movement and explicit clean elections.

The optional `--profile` mode expects a separate diagnostic binary exposing
Go pprof only on loopback. It is built with a Go overlay containing a test-only
`init` that starts `net/http/pprof` at `127.0.0.1:6060`, sets mutex
sampling to 1 in 5 events and block sampling to 1 ms. All production broker
binaries retain their existing listeners. The runner stores a 30-second CPU
sample from each broker alongside block, mutex and heap profiles, numeric
process/cgroup counters and the committed ledger. Restart verification and
offline reads compare all original-history digests, full committed replicas,
every newly acknowledged ordinary producer sequence and payload, both group
offsets and original transaction/deletion state.

The prior head's initial six-minute diagnostic run recorded 631 ordinary
acknowledgements, 946 offset commits, 11 acknowledged clean elections,
1,016,054 examined history records, 2,496 durable removals and 35 foreground
request failures. The final ledger, original history and all ordinary records
survived the all-broker restart and stopped-volume verification. The aggregate
30-second CPU profiles (90 seconds of process sampling) attributed 17.55% of
samples to certified compaction and the mutex profile attributed 2.37 s
cumulative contention to the nested recovery read views and 3.95 s to periodic
disk synchronization. Those profiles include scheduler effects and process
startup in mutex counters. The original implementation failed three focused
regressions for unrelated-partition blocking and repeated checkpoint/periodic
sync, which pass after the changes.


The first matched instrumented comparison ran for approximately six minutes per
binary on one host with one vCPU and 1 GiB per broker. Both deployments
preserved every acknowledged record and group offset across restart and
offline checks. Request-level failures were counted before the subsequent
test-client change to retry a complete generation-fenced heartbeat after a
transport interruption.

| Measurement | Prior head | Updated broker |
| --- | ---: | ---: |
| Ordinary acknowledgements/s | 1.75 | 3.64 |
| Consumer commits/s | 2.62 | 5.90 |
| Foreground request failures | 35 | 1 |
| Publish p95 / max | 4.484 / 10.357 s | 1.575 / 6.510 s |
| Commit p95 / max | 0.945 / 3.748 s | 0.428 / 3.062 s |
| Cluster heartbeat p95 / max | 21.55 / 518.83 ms | 8.42 / 155.02 ms |
| Process CPU | 309.56 s | 185.36 s |
| Peak sampled aggregate RSS | 1,140.71 MB | 1,157.29 MB |
| Peak sampled aggregate Go heap | 1,574.32 MB | 1,610.45 MB |
| Certification source records | 1,016,054 | 1,040,742 |
| Durable record removals | 2,496 | 3,508 |
| Kernel process read / write bytes | 7.46 / 189.53 MB | 2.04 / 386.96 MB |
| Process read-transfer bytes | 56.47 MB | 69.05 MB |
| Explicit clean elections | 11 | 11 |
| All-process restart verification | 36.28 s | 28.76 s |

The updated broker processed more than twice as many foreground operations,
removed 40.5% more history records, and used 40.1% less aggregate CPU. Process
physical writes increased with completed work; per acknowledged publish or
commit they decreased from about 120.2 to 112.5 kB. Peak sampled memory grew
slightly. Source scanning and device reads are separate measurements. The
number of client-side transport timeout log entries fell from 283 to 33.
Server-side generic publish errors fell from 32 to two, while typed routing
and availability responses remained observable. The strict first workload
still failed its zero-error assertion on one heartbeat transport timeout.
The independent restart and storage verifiers passed.

The first CPU profiles contained 13.79 and 11.53 sampled CPU seconds over
approximately 90 cumulative process-seconds. The nested multi-partition read
view's cumulative CPU declined from 1.31 to 0.52 seconds; the new page-local
view accounted for 0.93 seconds in the updated profile. The periodic sync
stack's cumulative mutex wait declined from 3.95 to 3.61 seconds, despite more
foreground operations. The profile includes startup, runtime scheduling and
different executed work, so these figures describe the sampled workload.
SDK batch-commit tests additionally verify repeated explicit coordinator
loading within the request deadline (four loading responses), cancellation or
assignment replacement, and preservation of the original offset vector.
