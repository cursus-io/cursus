# Event replay and Saga recovery

## Design and acceptance

Kafka 4.1 [LogLoader](https://github.com/apache/kafka/blob/4.1.0/storage/src/main/java/org/apache/kafka/storage/internals/log/LogLoader.java)
treats the log as authoritative and rebuilds derived indexes. Adopt an authoritative
committed boundary and explicit gap detection. Cursus also has aggregate versions
and replaceable snapshots. A paginated read fixes its inclusive aggregate end at the
first page and accepts a snapshot only on that page. A stale leader, a replaced
stream, or missing retained history must fail if it cannot produce the requested
contiguous suffix. Pinning avoids chasing concurrent appends and rereading snapshots.

Kafka [KIP-98](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
and its [4.1 TransactionManager](https://github.com/apache/kafka/blob/4.1.0/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java)
use a single durable commit decision and keep retries on the same producer session.
Cursus keeps its explicit transaction identity and epoch, committed-only event index
and stream reservation. Allow contiguous event versions under the same reservation
and expose them through one final commit. Never send abort after attempting commit.
An unresolved outcome remains actionable by retrying the same decision. Additional
staged records consume transaction admission capacity and recovery byte/work budgets.

For Saga deadlines, adopt the durable workflow principle of storing deadlines as
state and replaying work with stable identities. Cursus keeps the application-owned
worker and domain-specific compensations. An external effect executor must durably
deduplicate commands with its own side effect or provider idempotency key. Broker
transactions cover the recorded Saga state, commands, history and source offset.

Acceptance checks:

- Advance the snapshot and append concurrently between pages. Replay must return a
  contiguous suffix through the original end, or an explicit error on a gap.
- Lose a transaction commit response. No SDK may send abort after attempting commit.
  Check same-session retries and the visible state, commands, history and offset.
- Commit and abort multiple contiguous events in one stream. Check idempotent stage
  retry, competing writers, rejected versions and committed index reconstruction.
- Restart the deadline worker before and after emission, replay a duplicate deadline,
  and retry a failed compensation using the same command identity.
- Record pages, retries, logical bytes and records read, written and transferred for
  replay and recovery. Request counts alone cannot establish recovery cost.

## Application integration

Use `EventStore.AppendBatch` or `AggregateRepository.Save` with a batch-capable
store for a command that emits several events. Supply the aggregate version before
the first event. Broker transactions can also stage consecutive versions with
`TXN_APPEND_STREAM` and expose the batch with one `END_TXN` decision. The
transaction record and byte limits still apply.

Schedule or cancel a deadline inside the Saga transition handler with
`SagaState.ScheduleDeadline`, `ScheduleCompensationRetry` or `CancelDeadline`.
Returning a successful transition atomically persists its deadline changes. Keep a
durable inventory of active run IDs in the application or rebuild it from the
committed Saga history. On worker startup and on polling ticks, call
`DispatchDueDeadlines` for those runs. The application's publisher must place the
event on the Saga inbox, preserve its ID and use the emitted run key for routing.

Publishing due events does not clear the deadline. If a worker restarts after
publishing, it emits the same event identity again. The Saga commits the consumed
deadline, any generated commands, and the inbox offset together. A cancelled or
rescheduled occurrence is ignored. Compensation retry preserves the original
command ID so the external executor can use it as its idempotency key. Report
completion or failure back to the Saga through an explicit result event.
