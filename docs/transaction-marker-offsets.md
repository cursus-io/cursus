# Transactional offsets at a retained commit marker

## Design and validation

[Kafka's design](https://kafka.apache.org/40/design/design/) and
[KIP-98](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=66854913)
separate processing decisions from control records. Kafka 4.0.0
[CompletedFetch](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L212-L218)
advances the fetch position over a control batch without delivering it.
[ConsumerRecords.nextOffsets](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerRecords.java)
provides positions separately from the last application record.

Cursus retains an independent stream cursor. A processing client that stages
the last delivered offset plus one can leave its durable position pointing at
the COMMIT marker. After an idle period, deletion of the closed segment can
move the log start beyond that position. The client may resume at the retained
start while the stored offset remains out of range until another delivery.

Keep exact offsets by default. Allow an operator to opt a read-committed
group and topic into covering the adjacent, verified COMMIT marker in the
same processing transaction. Never infer marker identity from lag, an empty
fetch, or a gap after retention. Leave explicit group commits alone.

Regression checks must cover a split segment, repeat delivery cycles, abort,
ownership fencing, expired and unavailable evidence, non-marker records,
unknown decisions and a lost reply. Compare recovered positions with the
original transaction decision. Keep proof work on the live staging path,
with no additional recovery scans or separate metadata records.

## Configuration and limits

The default list is empty. Configure the same exact pairs on every broker
that may coordinate a processing transaction. Use only for groups that
consume read-committed data and stage the last processed offset plus one.

```yaml
transaction_marker_offsets:
  - group: order-workers
    topic: orders
```

For a single-partition `SEND_OFFSETS_TO_TXN` in an open processing transaction,
the broker checks membership and ownership as usual. Given requested position
`C`, it requires retained transactional data at `C-1` and the corresponding
typed COMMIT at `C`. It checks the producer, epoch, partition participation,
control bytes and final decision, and requires the marker below the flushed,
stable boundary. In a cluster, the local broker and leader must both be in
the ISR, with matching topic identity and lifecycle, no recovery replicas
and a known Raft committed watermark above the marker.

Only then does the broker stage `C+1`. It never scans ahead. A later
delivery remains pending. No group offset becomes visible on abort.
An open transaction remembers whether its stored position includes a marker.
Repeating the original request reuses that position even after a producer
epoch change, coordinator recovery, policy removal or inclusion in a larger
batch. Explicitly staging the higher position replaces the original request.
Submitting the old lower position after that is a regression. Prepared
transactions recover the stored position without re-evaluating the proof.
An explicit group commit, a new multi-partition request, an ABORT or an
unproven marker retains the usual offset semantics.
In particular a missing local replica, a reused producer epoch, unavailable
storage or expired evidence may leave the position at the requested offset.
An attempt to lower an already staged offset remains subject to regression
checks.

Opted-in requests perform at most two single-record reads with a 64 KiB
decoded budget each, plus local transaction status, participant and stability
index checks. Oversized records may prevent advancement. No remote proof
request, extra offset record or recovery read is required. The optional
`,"marker_included":true` adds 23 bytes per adjusted operation when serialized
in compact JSON, in addition to any change in the offset's decimal length.
Older snapshots without the flag represent exact requests. Upgrade all
coordinators before enabling the policy because older binaries cannot
preserve the retry flag. The default path performs no extra storage reads.

After rollout, verify the committed position after a normal transaction
against the marker and partition boundaries. Removing the pair disables
future adjustments. Neither enabling nor disabling this option rewrites
existing offsets. Investigate already expired positions separately.

Run `go test ./pkg/controller -run '^TestTransactionalMarker' -count=1`
for retention across two cycles, scope and ownership checks, replica
authority, open transaction retries after replay and a lost prepare response
followed by journal replay.
