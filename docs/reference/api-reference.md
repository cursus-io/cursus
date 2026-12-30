# API Reference

This document summarizes the Cursus TCP command API. The canonical response contract is defined in [Protocol Specification](../protocol-spec.md); this page is a command-oriented quick reference.

Cursus accepts only Wire v2: a required binary handshake followed by correlated `CRS2` frames with a 32-byte header, CRC32C, explicit compression, command ID, status, and request ID. Most application requests carry a `CRQ2` command payload; publish batches use `CBV2`. `CONSUME`, `STREAM`, and `READ_STREAM` can return multiple correlated stream frames. See the [Protocol Specification](../protocol-spec.md) for the canonical byte layout.

## Response Contract

Control-plane commands use one of these response forms:

```text
OK
OK key=value [key=value ...]
{"status":"OK", ...}
ERROR: <code> [key=value ...]
```

Clients should treat `OK`, `OK ...`, and JSON responses with `status:"OK"` as success. Clients should treat every `ERROR:` response as failure and branch on the machine-readable error code immediately after the prefix.

Wire v2 errors are always encoded as typed binary payloads with code, class, retryability, message, and fields. The text forms below describe the handler-level semantics, not an alternate transport.

## Connection Handshake

The first frame is the Wire v2 binary negotiation request. It selects exactly protocol version 2 and one mutually supported compression. `PROTOCOL_INFO` and application-level `NEGOTIATE` are not commands. Every data, coordinator, partition, admin, and broker-internal connection performs its own handshake.

## Topic Commands

### CREATE

```text
CREATE topic=<name> [partitions=<N>] [idempotent=<bool>] [event_sourcing=<bool>] [replication_factor=<N>] [min_in_sync_replicas=<N>] [cleanup_policy=<delete|compact|delete,compact>] [retention_hours=<N>] [retention_bytes=<N>] [partitioner=<hash_key|fixed_hash_key|round_robin>] [auth_policy=<open|deny_write|deny_read|acl>] [read_acl=<principal[,principal]>] [write_acl=<principal[,principal]>]
```

Creates a topic or patches an existing definition. Defaults apply only when the topic is missing. On an existing topic, omitted fields are preserved and explicit `0`, `false`, or empty ACL values are authoritative. Partitions can only increase; replication factor, idempotent mode, and event-sourcing mode are immutable after creation.

Success:

```text
OK topic=<name> partitions=<N> cleanup_policy=<policy> partitioner=<policy> auth_policy=<policy> read_acl=<csv> write_acl=<csv> retention_hours=<N> retention_bytes=<N> revision=<N> replication_factor=<N> idempotent=<bool> event_sourcing=<bool> lifecycle_epoch=<N> min_in_sync_replicas=<N|default> effective_min_in_sync_replicas=<N>
```

Clients decode response fields by name and must not depend on presentation order.

Common errors:

```text
ERROR: missing_topic expected="CREATE topic=<name> [partitions=<N>]"
ERROR: invalid_topic_name topic=<name> reason="..."
ERROR: invalid_partitions reason="must be a positive integer"
ERROR: invalid_replication_factor reason="must be a positive integer"
ERROR: invalid_min_in_sync_replicas value=<N> replication_factor=<N>
ERROR: invalid_topic_policy field=cleanup_policy reason="..."
ERROR: unsupported_topic_policy field=cleanup_policy reason="..."
ERROR: create_topic_failed reason="..."
```

### DELETE

```text
DELETE topic=<name> [if_exists=<true|false>]
```

Deletes a topic through the admin-only lifecycle path. With `if_exists=false`, a missing topic returns `topic_not_found`. Use `if_exists=true` only when an explicitly approved GitOps deletion must be safely retried. Active consumer-group members and open/committing transactions block deletion. Inactive groups and offsets, producer sequence state, target-topic operations in terminal transactions, and event-sourcing state are removed with the topic lifecycle. `__consumer_offsets` cannot be deleted.

Success:

```text
OK topic=<name> deleted=true
OK topic=<name> deleted=false
OK topic=<name> deleted=true cleanup_pending=true
```

`cleanup_pending=true` means the durable logical deletion succeeded and node-local physical cleanup is queued for reconciliation; it is not permission to recreate the name until every broker has converged.

DELETE and TRUNCATE check subscriptions even before the first offset commit.
They reject active members, pending transaction offset reservations, and
inactive groups with other-topic state or pattern subscriptions. Current
cleanup removes an entire group, so it cannot safely clean only one topic of a
shared group. These protections also apply to already-committed cleanup retries.

Common errors:

```text
ERROR: missing_topic expected="DELETE topic=<name>"
ERROR: invalid_topic_name topic=<name> reason="..."
ERROR: invalid_if_exists value="..."
ERROR: topic_not_found topic=<name>
ERROR: topic_delete_blocked topic=<name> reason="..."
ERROR: internal_topic_delete_forbidden topic=<name>
ERROR: delete_topic_failed reason="..."
```

### ALTER_TOPIC_CONFIG

```text
ALTER_TOPIC_CONFIG topic=<name> min_in_sync_replicas=<N|default>
```

The integer must be between 1 and the topic replication factor. `default` removes the durable topic override and uses the broker value. Omitting the optional field from an existing manifest or snapshot has the same fallback meaning.

Success:

```text
OK topic=<name> min_in_sync_replicas=<N|default> effective_min_in_sync_replicas=<N>
```

### TRUNCATE

```text
TRUNCATE topic=<name> expected_revision=<N>
```

Resets the topic's data while retaining its definition and identity. This command is admin-only and requires the last observed non-zero definition revision. A mismatch fails with `topic_revision_conflict`; there is no unguarded form.

Success:

```text
OK topic=<name> truncated=true revision=<N> lifecycle_epoch=<N> leo=0 hwm=0
OK topic=<name> truncated=true revision=<N> lifecycle_epoch=<N> leo=0 hwm=0 cleanup_pending=true
```

Success advances both definition revision and lifecycle epoch, empties all partitions, removes inactive groups and offsets, clears producer sequence and terminal transaction references, and resets event-sourcing state. Active group members and open/committing transactions block the operation. `cleanup_pending=true` means the new logical lifecycle is committed but the topic remains fenced on a broker until local cleanup converges.

Common errors:

```text
ERROR: missing_expected_revision command=TRUNCATE
ERROR: invalid_expected_revision value="..."
ERROR: topic_revision_conflict topic=<name> expected=<N> reason="..."
ERROR: topic_truncate_blocked topic=<name> reason="..."
ERROR: internal_topic_truncate_forbidden topic=<name>
ERROR: truncate_topic_failed topic=<name> reason="..."
```

Do not emulate truncation with `DELETE` plus `CREATE`: deletion changes topic identity and does not provide lifecycle-epoch fencing.

Legacy `TRUNCATE` conflicts on the old revision after completed success. Its
revision-only guard cannot distinguish a deleted/recreated same-name topic
whose revision happens to match. The Go SDK does not automatically retry an
ambiguous legacy response. Do not fetch a fresh revision to resolve an unknown
outcome; use the instance-bound command when retry or recreation fencing is needed.

### TRUNCATE_INSTANCE

```text
TRUNCATE_INSTANCE topic=<name> expected_revision=<N> expected_instance=<instance_id>
OK topic=<name> truncated=true revision=<N+1> lifecycle_epoch=<E+1> leo=0 hwm=0 instance_id=<id> [replayed=true] [cleanup_pending=true]
```

Wire command 61 is admin-only and has the same internal-topic, active/shared/
pattern group, unresolved reservation and transaction protections as TRUNCATE.
Persist the instance/revision pair from CREATE, DESCRIBE or an explicit admin
update before submission. The first call requires a matching pair; a retry
requires a durable receipt for that exact pair. Other instances and unproven
old revisions return `topic_revision_conflict` without mutation. Invalid or
missing instance syntax returns `invalid_expected_instance`; an unsupported
cluster returns `truncate_receipt_unsupported`. There is no legacy fallback.

The receipt survives restart, Raft replay and snapshots until a later definition
revision invalidates it. A replay preserves new records, groups, offsets and
transaction/event state. Its zero LEO/HWM are the historical reset result,
not current offsets. `cleanup_pending` describes the responding broker only;
neither its absence nor `replayed=true` certifies materialization on all replicas.
Inspect per-broker readiness, topic/replica materialization and ISR before resuming
dependent traffic. See the [acceptance matrix](../core/truncate-acceptance-audit.md)
and [upgrade runbook](../operations/upgrade-and-recovery.md).

### LIST

```text
LIST
```

Success:

```text
OK count=<N> topics=<comma-separated-topic-names>
```

When no topics exist, the broker returns:

```text
OK count=0 topics=
```

### DESCRIBE

```text
DESCRIBE topic=<name>
```

Success is a JSON topic metadata object with `status:"OK"`. Its additive `definition` object contains the same revision, replication factor, modes, partition count, and policy returned by `CREATE`; the existing `partitions` and `policy` fields remain available.

Common errors:

```text
ERROR: missing_topic expected="DESCRIBE topic=<name>"
ERROR: topic_not_found topic=<name>
ERROR: marshal_metadata_failed reason="..."
```

### HELP

```text
HELP
```

Success:

```text
OK commands=<comma-separated-command-names>
```

## Publish Commands

### PUBLISH

```text
PUBLISH topic=<name> [partition=<N>] [key=<routing-key>] [producerId=<id>] [seqNum=<N>] [epoch=<N>] [isIdempotent=<bool>] [acks=0|1|all|-1] message=<payload>
```

Because `message=` captures the rest of the line, put optional parameters before `message=`.

Transaction metadata fields are not accepted on client `PUBLISH`; use the transaction commands for transactional records. Direct `transactional_id`, `transaction_state`, or `transaction_marker` injection returns `ERROR: transaction_metadata_forbidden command=PUBLISH`.

`acks` belongs to the publish request or publisher configuration; it is not topic metadata. For `acks=1` or `acks=all`, success is a JSON ack response with `status:"OK"`. `acks=0` emits no external response frame. `acks=1` responds after the leader's durable local append while bounded ordered follower replication continues; a leader failure before commit can lose the record. `acks=all` and `acks=-1` are aliases: the broker first requires the current ISR to meet the topic-effective minimum, then waits for the captured ISR and lifecycle-fenced committed HWM. Read-committed consumers remain bounded by committed HWM. Non-ISR failures do not delay the success response.

`PUBLISH` may include `partition=<N>` to target a partition explicitly; otherwise the topic partition policy selects the partition. Idempotent publish uses `(producerId, epoch, seqNum)` per partition: each new `(producerId, epoch)` sequence starts at `seqNum=1`, higher epochs fence older producer sessions, lower epochs are rejected as stale, and `seqNum=0` disables dedup for that message. Distributed recovery writes snapshot version 11, 12 with cooperative ownership, 13 after cooperative runtime activation, 14 after transaction-history activation, or 15 after cooperative partition growth activation. The local Raft marker is version 16. See the [upgrade runbook](../operations/upgrade-and-recovery.md) before restoring older persistent state.

The effective minimum is the topic `min_in_sync_replicas` override when present and broker `min_insync_replicas` otherwise. Standalone has one replica, so `1`, `all`, and `-1` share the local durable-append completion point when the effective minimum is 1; `all`/`-1` reject when it is greater than 1. Idempotent publishers must use `all` or `-1`; `0` and `1` fail before append or sequence mutation.

Common errors:

```text
ERROR: missing_topic command=PUBLISH
ERROR: missing_message command=PUBLISH
ERROR: topic_not_found topic=<name>
ERROR: partition_not_found partition=<N>
ERROR: invalid_acks value=<value>
ERROR: invalid_seq_num reason="..."
ERROR: invalid_epoch reason="..."
ERROR: stale_producer_epoch reason="..."
```

### REPLICATE_MESSAGE

Internal replication command used between brokers. In distributed mode this command requires `internal_token=<shared-token>` before `payload=`. External clients and SDKs must not call it directly.

Success:

```text
OK
```

Common errors:

```text
ERROR: internal_auth_not_configured command=REPLICATE_MESSAGE
ERROR: internal_command_unauthorized command=REPLICATE_MESSAGE
ERROR: missing_payload command=REPLICATE_MESSAGE
ERROR: unmarshal_failed reason="..."
ERROR: topic_not_found topic=<name>
ERROR: partition_not_found partition=<N>
ERROR: cluster_metadata_unavailable command=REPLICATE_MESSAGE
ERROR: partition_metadata_not_found topic=<name> partition=<N>
ERROR: missing_leader_fence command=REPLICATE_MESSAGE
ERROR: NOT_PARTITION_LEADER leader=<broker-id> requested_leader=<broker-id>
ERROR: STALE_LEADER_EPOCH current=<N> requested=<N>
ERROR: invalid_commit_watermark reason="..."
ERROR: replica_append_failed reason="..."
ERROR: replica_index_prepare_failed reason="..."
ERROR: replica_index_failed reason="..."
```

## Consume Commands

### CONSUME

```text
CONSUME topic=<name> group=<group> partition=<N> offset=<N> member=<member-id> [isolation=<read_committed|read_uncommitted>] [batch=<1..8192>] [wait_ms=<1..30000>]
```

`CONSUME` returns binary message frames. For consumer groups, the broker uses the committed offset for `(topic, group, partition)` as the authoritative resume point when one exists; otherwise the earliest offset policy is `0`. `CONSUME` is a stateless partition-leader read: ownership, liveness, and generation fencing are enforced by coordinator commands, not on the data path. The default isolation is `read_committed`, which hides unresolved and aborted transactional records. `isolation=read_uncommitted` returns the raw committed log, including transaction metadata and control markers.

The broker caps each fetch at 8,192 records and 64 MiB of decoded record data,
so the returned batch can contain fewer records than requested. `wait_ms` enables
a notification-driven long poll. It stops on request cancellation or deadline,
and the effective wait never exceeds the remaining request deadline.

Common errors:

```text
ERROR: invalid_consume_syntax
ERROR: missing_topic command=CONSUME
ERROR: missing_partition command=CONSUME
ERROR: missing_offset command=CONSUME
ERROR: missing_member command=CONSUME
ERROR: invalid_partition
ERROR: invalid_offset
ERROR: invalid_isolation isolation=<value>
ERROR: invalid_batch maximum=8192
ERROR: fetch_batch_too_large requested=<N> maximum=8192
ERROR: invalid_wait_ms maximum=30000
ERROR: fetch_wait_too_large requested=<N> maximum=30000
ERROR: NOT_LEADER leader=<host:port>
ERROR: OFFSET_OUT_OF_RANGE requested=<N> earliest=<N> latest=<N>
```

### STREAM

Continuous push-mode consume command.

```text
STREAM topic=<name> group=<group> partition=<N> offset=<N> member=<member-id> [isolation=<read_committed|read_uncommitted>] [batch=<1..8192>]
```

`STREAM` returns one or more correlated Wire stream frames:

```text
[CBV2 batch payload]
[empty payload]                                 # keepalive
[STREAM_CONTROL type=CLOSE ... payload]         # stream end
```

Clients must treat zero-length frames as keepalive. Like `CONSUME`, `STREAM` is a stateless partition-leader data path and does not validate group ownership or generation on every read. `STREAM` uses the same `isolation` contract as `CONSUME`; the default is `read_committed`. A `STREAM_CONTROL type=CLOSE` frame is a graceful terminator; `reason=offset_out_of_range` means the requested stream offset is older than the retained log. Clients should close the socket and resume through the consumer group offset contract or reset according to policy. Raw TCP disconnect without a close control frame remains possible on broker crash or network failure and should be treated as retryable.

`STREAM` uses the same 8,192-record and 64 MiB decoded-data limits for each
pushed batch.

The broker does not commit offsets when records are written to a stream socket or when the stream closes. The client must commit the next offset explicitly after processing, using its current member and generation. This keeps stream delivery consistent with the at-least-once consumer-group contract.

Common errors:

```text
ERROR: invalid_stream_syntax
ERROR: missing_topic command=STREAM
ERROR: missing_partition command=STREAM
ERROR: missing_offset command=STREAM
ERROR: missing_member command=STREAM
ERROR: invalid_isolation isolation=<value>
ERROR: NOT_LEADER leader=<host:port>
```

## Consumer Group Commands

### REGISTER_GROUP

```text
REGISTER_GROUP topic=<name> group=<group>
REGISTER_GROUP topics=<topic-1>,<topic-2>[,...] group=<group>
REGISTER_GROUP pattern=<glob> group=<group>
```

Success:

```text
OK group=<group> topic=<name> registered=true
```

The multi-topic forms durably register the concrete topic-partition expansion. Multi-topic members omit `topic` from `JOIN_GROUP`/`SYNC_GROUP` and receive `topic_assignments=<topic>:P<partition>,...`.

For an eager single-topic group, stop its consumers and resolve any pending transactional offset reservations before expanding it. Increase the topic's partition count with `CREATE`, then run the same `REGISTER_GROUP` command before restarting the consumers. The broker preserves the committed offsets on existing partitions and opens a new registration epoch. New partitions have no committed offset and follow the consumer's offset reset policy. Use `earliest` when records published to new partitions must be read from their beginning.

A cooperative single-topic group picks up increased partition counts through
membership heartbeats after the broker advertises
`consumer_cooperative_partition_growth`. It preserves its registration epoch,
committed offsets and retained grants. A moved partition waits for revocation
and any outstanding transaction reservation. The consumer's offset reset
policy determines the starting offset of each new partition.

Partition growth can change the destination of later messages with the same
key. Configure Saga inbox, command, history and state topics with
`partitioner=fixed_hash_key` when their existing key placement must be
preserved. The broker accepts this setting on an existing hash-key topic at
its current partition count. It then rejects changes to the partition count
and partitioner. Select the intended partition count before enabling it.

### JOIN_GROUP

```text
JOIN_GROUP topic=<name> group=<group> member=<member-id>
```

A fresh join atomically registers a missing group for the topic. Use
`REGISTER_GROUP` to provision an empty group before its first member or to
expand an inactive single-topic group after topic growth.

Success:

```text
OK member=<assigned-member-id> generation=<N>
```

### SYNC_GROUP

```text
SYNC_GROUP topic=<name> group=<group> member=<assigned-member-id>
```

Success:

```text
OK member=<assigned-member-id> generation=<N> assignments=<partition-list>
```

### HEARTBEAT

```text
HEARTBEAT topic=<name> group=<group> member=<assigned-member-id> [generation=<N>]
```

Success:

```text
OK member=<assigned-member-id> generation=<N>
```

### LEAVE_GROUP

```text
LEAVE_GROUP topic=<name> group=<group> member=<assigned-member-id>
```

Success:

```text
OK group=<group> member=<assigned-member-id> left=true
```


### LIST_OFFSETS

```text
LIST_OFFSETS topic=<name> [partition=<N>]
```

Returns retained and readable offset bounds for all partitions or one partition.
Bounds are local to the contacted broker. Query the partition leader to
check a lagging replica. A recovery error on any requested partition fails
the entire command. Retry without resetting the consumer position.

```text
OK topic=<name> partitions=<N> offsets=P0:earliest=<N>:latest=<N>:leo=<N>:hwm=<N>,P1:earliest=<N>:latest=<N>:leo=<N>:hwm=<N>
```

`latest` is the next readable committed offset and is the value SDKs should use for `auto_offset_reset=latest`. `leo` is the log end offset, and `hwm` is the high-water mark before the broker caps reads to the flushed durable tail.

Errors:

```text
ERROR: missing_topic command=LIST_OFFSETS
ERROR: topic_not_found topic=<name>
ERROR: invalid_partition command=LIST_OFFSETS
ERROR: partition_not_found partition=<N>
ERROR: partition_recovery_pending topic=<name> partition=<N>
```

### FETCH_OFFSET

```text
FETCH_OFFSET topic=<name> group=<group> partition=<N>
```

Success:

```text
OK offset=<nextOffset>
```

When no offset has been committed, the broker returns `OK offset=0`.

Use `FETCH_OFFSET topic=<name> group=<group> partitions=0,2` to read multiple
stable offsets from the same coordinator. The response is
`OK offsets=P0:<nextOffset>,P2:<nextOffset>`. See the
[protocol specification](../protocol-spec.md) for the batch limit and
mixed-version fallback.

### COMMIT_OFFSET

```text
COMMIT_OFFSET topic=<name> group=<group> partition=<N> offset=<nextOffset> member=<member-id> generation=<N>
```

The offset is the next offset to read after successful processing. Commits are monotonic per `(topic, group, partition)`: a commit lower than the current offset fails and does not rewind the group. `member` and `generation` are required, and the member must own the partition in that generation.

Success:

```text
OK
```

Common errors:

```text
ERROR: invalid_offset
ERROR: missing_generation command=COMMIT_OFFSET
ERROR: invalid_generation command=COMMIT_OFFSET
ERROR: offset_regression reason="..."
ERROR: GEN_MISMATCH current=<N> requested=<N> group=<group> member=<member-id>
ERROR: NOT_OWNER partition=<N> member=<member-id> group=<group> generation=<N>
ERROR: member_not_found member=<member-id> group=<group>
ERROR: offset_manager_not_available
ERROR: commit_offset_failed reason="..."
```
### BATCH_COMMIT

```text
BATCH_COMMIT topic=<name> group=<group> member=<member-id> generation=<N> offsets=P0:<nextOffset>,P1:<nextOffset>
```

Success:

```text
OK batched=<N>
```

The `P` prefix in each partition entry is required. The broker validates `member` and `generation` before applying the batch and rejects the whole batch if any partition is no longer owned by that member.

Common errors:

```text
ERROR: invalid_batch_commit_format
ERROR: invalid_batch_commit_entry reason=<reason>
ERROR: missing_generation command=BATCH_COMMIT
ERROR: invalid_generation command=BATCH_COMMIT
ERROR: duplicate_partition partition=<N> group=<group> topic=<topic>
ERROR: no_valid_offsets
ERROR: offset_regression reason="..."
ERROR: GEN_MISMATCH current=<N> requested=<N> group=<group> member=<member-id>
ERROR: NOT_OWNER partition=<N> member=<member-id> group=<group> generation=<N>
ERROR: member_not_found member=<member-id> group=<group>
ERROR: offset_manager_not_available
ERROR: bulk_commit_failed reason="..."
```
### GROUP_STATUS

```text
GROUP_STATUS group=<group>
```

Success is a JSON group status response with `status:"OK"`.

### FIND_COORDINATOR

```text
FIND_COORDINATOR group=<group>
```

Success:

```text
OK host=<host> port=<port>
```

In distributed mode, non-coordinator brokers can return:

```text
ERROR: NOT_COORDINATOR host=<host> port=<port>
```

## Cluster Commands

### METADATA

```text
METADATA topic=<name>
```

Success is a text response:

```text
OK topic=<name> partitions=<N> leaders=<csv> epochs=<csv> revision=<N> replication_factor=<N> idempotent=<bool> event_sourcing=<bool> cleanup_policy=<policy> partitioner=<policy> auth_policy=<policy> read_acl=<csv> write_acl=<csv> retention_hours=<N> retention_bytes=<N> lifecycle_epoch=<N>
```

Common errors:

```text
ERROR: missing_topic command=METADATA
ERROR: topic_not_found topic=<name>
ERROR: fsm_not_available
ERROR: distribution_not_enabled
```

### CLUSTER_STATUS

`CLUSTER_STATUS` returns `OK cluster=<json>` in distributed mode. The JSON document contains the non-secret active internal credential generation, Raft leader address and indexes, active/inactive broker counts, partition leader epochs and committed HWMs, plus the expected, assigned, active, and in-sync replica counts. Cluster totals include leaderless, under-replicated, assignment-deficient, inactive-replica, `min.insync.replicas`-unsatisfied, and recovery-pending partitions. It also reports node-local topic and replica materialization counts.

`recovery_pending_partitions` counts partitions with one or more replicas quarantined after a verified replication gap. Each affected partition sets `recovery_pending=true`, lists the broker IDs in `recovery_replicas`, and includes `replica_recovery_pending` in its bounded `reasons` list. The quarantined broker remains assigned but stays outside ISR until bounded catch-up and prefix verification succeed. New leader writes to the partition are rejected while that recovery marker is active.

`topic_materialization_pending` and `replica_materialization_pending` distinguish metadata that has not materialized locally from topology-only under-replication. `healthy=true` requires every defined partition to have its exact distinct replica count on active brokers, an active assigned leader, a full active ISR that satisfies the effective minimum, no recovery marker, and no pending local materialization.

When topic cleanup is pending, `topic_materialization_issues` identifies the local topic, operation, pending time, error and (for truncate) revision/lifecycle epoch. Its optional `consumer_cleanup` entry reports group/epoch, committed scan boundary, cursor, decoded records, serialized bytes, page attempts and retry reason. The list is omitted when empty; counts and details describe this broker, not an acknowledgement from every replica. A committed administrative response does not imply that this list is empty. Read failures remain pending. An intact first record exceeding the ordinary 1 MiB turn budget can progress under an exclusive reservation up to the durable format limit; malformed or over-limit records still fail closed. These counters do not describe all startup, ownership or administrative-admission replay work. Generic distributed internal-topic compaction remains disabled; separate default-off certified history compaction is supported. See [large-record progress](../core/cleanup-record-progress.md) and [history compaction](../consumer-history-compaction.md) for costs and activation requirements.

Common errors are `ERROR: distribution_required command=CLUSTER_STATUS`, `ERROR: fsm_not_available command=CLUSTER_STATUS`, and `ERROR: marshal_cluster_status_failed reason="..."`.

### ELECT_LEADER

`ELECT_LEADER topic=<name> partition=<N> broker=<broker-id>` transfers leadership to an active replica already in the partition ISR. The Raft FSM rejects stale topic instances and topology changes, and rejects elections while replica recovery is pending. A successful change increments `leader_epoch` while preserving `committed_hwm`, replicas, and ISR. Retrying an election whose target is already leader succeeds with `changed=false` while the topology checks still pass.

Success:

```text
OK topic=<name> partition=<N> previous_leader=<broker-id> leader=<broker-id> leader_epoch=<N> changed=<true|false>
```

Common errors:

```text
ERROR: distribution_required command=ELECT_LEADER
ERROR: missing_broker command=ELECT_LEADER
ERROR: partition_not_found topic=<name> partition=<N>
ERROR: leader_election_rejected topic=<name> partition=<N> broker=<id> reason="..."
ERROR: leader_election_result_unavailable topic=<name> partition=<N>
```

This command does not add replicas, expand ISR, or perform data movement.

### REASSIGN_PARTITION

`REASSIGN_PARTITION topic=<name> partition=<N> replicas=<broker-a,broker-b,...>` changes one partition's replica set through the Raft metadata log. Expansion may add one replica beyond the configured replication factor so that the destination can catch up. Removal is accepted only when every target replica is already in ISR, the current leader remains, and the result has exactly the configured replication factor. Add the destination and wait until it enters ISR. If the replica being removed is the leader, use `ELECT_LEADER` to transfer leadership to an in-sync replica in the final set. Then submit the final replica set without the source.

If the apply wait ends with `replica_reassignment_outcome_unknown`, check the current assignment before retrying. An admitted Raft entry may still apply after the wait ends.

### RAFT_APPLY

Internal replication command used by distributed brokers. In distributed mode this command requires `internal_token=<shared-token>` before `type=`. External clients and SDKs must not call it directly.

Success:

```text
OK
```

Common errors:

```text
ERROR: internal_auth_not_configured command=RAFT_APPLY
ERROR: internal_command_unauthorized command=RAFT_APPLY
ERROR: missing_required_params command=RAFT_APPLY params=type,payload
ERROR: empty_required_params command=RAFT_APPLY params=type,payload
ERROR: distribution_required command=RAFT_APPLY
ERROR: invalid_payload_json reason="..."
ERROR: raft_apply_failed reason="..."
```

## Event Sourcing Commands

Event-sourcing commands are routed by aggregate `key`. In distributed mode, the broker handling the command must be the leader for the aggregate partition. A non-leader broker returns:

```text
ERROR: NOT_LEADER leader=<host:port>
```

Clients and SDKs should reconnect to that leader and retry. Followers index replicated event-sourcing records, apply quorum-replicated snapshots, and can pull missing snapshots from the partition leader with token-authenticated internal catch-up commands after restart. Partitions restore a synced high-watermark checkpoint with durable-tail clamping, so committed reads remain bounded by the last successful committed tail.



### INIT_PRODUCER_ID

```text
INIT_PRODUCER_ID transactional_id=<id>
```

Initializes or reinitializes a broker-managed producer session for a transactional id. Success: `OK transactional_id=<id> producerId=<producer-id> epoch=<N>`. Reinitialization bumps `epoch` and fences older producers for that `transactional_id`. If the transaction is already `committing`, the broker rejects reinitialization so the prepared commit can be retried or recovered. After `transactional_id_expiration_ms`, completed transactions discard staged payloads but retain a compact producer-epoch tombstone in coordinator snapshots. Active `open` and `committing` transactions remain available for recovery.

### BEGIN_TXN

```text
BEGIN_TXN transactional_id=<id> producerId=<producer-id> epoch=<N>
```

Starts a broker-managed transaction using the `producerId` and `epoch` returned by `INIT_PRODUCER_ID`. In distributed mode, `transactional_id` maps to a durable logical coordinator shard; route transaction commands to the owner returned by `FIND_COORDINATOR transactional_id=<id>`. Shard ownership changes advance a coordinator epoch that fences the previous owner. Success: `OK transactional_id=<id> state=open producerId=<producer-id> epoch=<N>`. One initialized epoch may begin one transaction. After commit or abort, call `INIT_PRODUCER_ID` before the next begin; otherwise the broker returns `producer_reinitialization_required`. An uncertain `END_TXN` may still be retried with the completed epoch.

### TXN_PUBLISH

```text
TXN_PUBLISH transactional_id=<id> topic=<topic> [partition=<N>] producerId=<producer-id> seqNum=<N> epoch=<N> [key=<key>] message=<payload>
```

Appends one unresolved record immediately through the normal partition-leader path. `seqNum` is required and makes retries idempotent even on non-idempotent topics. The record remains invisible to `read_committed` until its commit marker and final coordinator decision agree. Explicit abort and `transaction_timeout_ms` timeout resolution append abort markers. The producer and epoch must match `BEGIN_TXN`; stale epochs are fenced.

### SEND_OFFSETS_TO_TXN

```text
SEND_OFFSETS_TO_TXN transactional_id=<id> producerId=<producer-id> epoch=<N> topic=<topic> group=<group> member=<member> generation=<N> offsets=P<partition>:<nextOffset>,P<partition>:<nextOffset>
```

Stages consumer offsets in the transaction. The broker validates group member, generation, lifecycle epoch, topic-partition ownership, and monotonic offsets at stage and commit time. Callers may repeat this command for multiple topics in the same `(group, member, generation, registrationEpoch)` session. Finalization applies the complete set atomically under one membership fence.

### END_TXN

```text
END_TXN transactional_id=<id> producerId=<producer-id> epoch=<N> result=<commit|abort>
```

Commit validates the transaction, appends staged source offsets as unresolved records in `__consumer_offsets`, registers those partitions as participants, persists `prepare_commit`, appends markers to every output and offset partition, and finally persists `committed`. The same final decision exposes output and offsets; committed offsets are subsequently materialized as ordinary revised snapshots for long-term recovery. Abort persists `prepare_abort`, appends abort markers, and persists `aborted`; the timeout monitor uses the same path. Recovery retries either prepared state on its current coordinator-shard owner. Ownership and timeout work are distributed across active brokers, and the marker's durable coordinator-shard epoch rejects stale owners after reassignment independently of producer fencing. Repeated finalization is idempotent. This provides exactly-once processing for Cursus source offsets and Cursus output records, not external side effects.

### TXN_STATUS

```text
TXN_STATUS transactional_id=<id>
```

Returns transaction state and staged operation counts.

### APPEND_STREAM

```text
APPEND_STREAM topic=<name> key=<aggregate-key> version=<N> [event_type=<type>] [schema_version=<N>] [metadata=<json>] message=<payload>
```

Success:

```text
OK version=<N> offset=<N> partition=<N>
```

Common errors:

```text
ERROR: missing_topic
ERROR: missing_key
ERROR: missing_version
ERROR: invalid_version
ERROR: missing_message
ERROR: topic_not_found topic=<name>
ERROR: event_sourcing_not_enabled topic=<name>
ERROR: version_conflict current=<N> expected=<N>
ERROR: append_stream_failed reason="..."
```

### READ_STREAM

```text
READ_STREAM topic=<name> key=<aggregate-key> [from_version=<N>]
```

Success returns a JSON envelope frame with `status:"OK"`, followed by a binary batch frame containing committed events. Error envelopes use JSON with `status:"ERROR"`. `from_version` must be a positive integer; invalid values return `invalid_from_version`.

### STREAM_VERSION

```text
STREAM_VERSION topic=<name> key=<aggregate-key>
```

Success:

```text
OK version=<N>
```

### SAVE_SNAPSHOT

```text
SAVE_SNAPSHOT topic=<name> key=<aggregate-key> version=<N> message=<payload>
```

Success:

```text
OK version=<N> partition=<N>
```

Common errors:

```text
ERROR: snapshot_version_exceeds_stream version=<N> current=<N>
ERROR: snapshot_save_failed reason="..."
```

### READ_SNAPSHOT

```text
READ_SNAPSHOT topic=<name> key=<aggregate-key>
```

Success when a snapshot exists:

```text
OK snapshot={"version":500,"payload":"..."}
```

Success when no snapshot exists:

```text
OK snapshot=null
```


## Topic Policy Notes

- With `enable_sasl=true`, protected commands require connection or inline authentication. Every user must declare at least one of `admin`, `topic.read`, `topic.write`, `group`, `transaction`, or `*`; invalid authentication configuration fails startup. Cross-boundary commands require every applicable permission. Missing authentication returns `authentication_required`, and missing coarse permission returns `NOT_AUTHORIZED_FOR_OPERATION`. Per-topic `auth_policy=acl` is evaluated afterward with `read_acl`/`write_acl` and returns `NOT_AUTHORIZED_FOR_TOPIC` on denial. This is a token contract, not a mechanism-specific SASL byte protocol; use TLS/mTLS and network controls for broker exposure.
- Topics expose `retention_hours` and `retention_bytes` policy metadata. `0` means broker default. Reads before the earliest retained offset fail with `ERROR: OFFSET_OUT_OF_RANGE requested=<N> earliest=<N> latest=<N>`. SDKs should apply `auto_offset_reset` (`earliest`, `latest`, or `error`) to decide whether to reset or fail; `latest` should use `LIST_OFFSETS latest`, the next readable committed offset.
- `partitioner=hash_key` uses FNV-1a 64-bit hash modulo partition count for keyed messages and round-robin for missing keys. `partitioner=round_robin` ignores keys. Increasing partition count can remap future records for an existing key. `fixed_hash_key` uses the same hash function and keeps the partition count fixed.

## Server-Level Errors

Malformed frames and handler failures also use the same error prefix:

```text
ERROR: decode_failed reason="..."
ERROR: malformed_input reason=missing_topic_or_payload
ERROR: command_failed reason="..."
ERROR: empty_command_response
ERROR: unknown_command command=<name>
ERROR: empty_command
```


### Bounded fetch continuation and connection lifecycle

`CONSUME` returns an empty batch when its effective long-poll deadline expires;
explicit cancellation remains an error. In-flight requests do not consume the
connection's idle timeout. An empty read caused by filtered transaction records
retains its scan position for the next poll on the same connection. This scan
position is not a consumer-group commit; reconnecting uses the normal offset
resolution rules. `STREAM` likewise retains scan progress without advancing its
delivered offset until records are written.

Request payload admission allows one executing payload per connection, with only
a fixed-size header read ahead. A broker-wide 256 MiB limit reserves encoded plus
decoded request payload sizes until processing finishes. Admission failure closes
the connection before payload allocation; clients should reconnect with backoff.
