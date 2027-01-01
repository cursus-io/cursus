package controller

import (
	"fmt"
	"slices"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
)

// includeCommitMarker runs after ownership validation, before AddOffsets freezes
// the position for replication, reservations and replay. Never issue a separate
// group commit. Limit speculative reads to one source partition per request.
func (ch *CommandHandler) includeCommitMarker(ops, staged []transaction.OffsetOperation) {
	if len(ops) != 1 || ch.Config == nil || len(ch.Config.TransactionMarkerOffsets) == 0 {
		return
	}
	op := &ops[0]
	if op.Offset == 0 || op.Topic == config.ConsumerOffsetsTopicName ||
		!slices.Contains(ch.Config.TransactionMarkerOffsets, config.TransactionMarkerOffset{Group: op.Group, Topic: op.Topic}) {
		return
	}
	// Only prove new positions. AddOffsets checks retries and regressions
	// against the durable choice, including multi-partition retries.
	for _, prev := range staged {
		if prev.Topic == op.Topic && prev.Group == op.Group && prev.Partition == op.Partition && op.Offset <= prev.Offset {
			return
		}
	}
	t, p, err := ch.getTopicAndPartition(op.Topic, op.Partition)
	if err != nil {
		return
	}
	def := t.Definition()
	if !ch.markerReplicaReady(*op, def) {
		return
	}
	var proven bool
	err = p.WithReadView(func(view *topic.PartitionReadView) error {
		if op.Offset >= view.CommittedEnd() || op.Offset-1 < view.FirstOffset() {
			return nil
		}
		// Read separately: a segment can roll between the delivery and its marker.
		// Never infer record type from an empty read-committed page or offset gap.
		marker, ok := markerOffsetRecord(view, op.Offset)
		if !ok || marker.TransactionMarker != types.TransactionMarkerCommit || marker.TransactionalID == "" {
			return nil
		}
		data, ok := markerOffsetRecord(view, op.Offset-1)
		if !ok || data.TransactionMarker != types.TransactionMarkerNone || data.TransactionState != types.TransactionStateOpen ||
			data.TransactionalID != marker.TransactionalID || data.Epoch != marker.Epoch {
			return nil
		}
		source, err := ch.TxnManager.Status(marker.TransactionalID)
		if err != nil || source.State != transaction.StateCommitted || source.Epoch != marker.Epoch ||
			source.Producer != data.ProducerID || marker.TransactionState != types.TransactionStateCommitted ||
			marker.Payload != transactionControlMarkerPayload || ch.validateTransactionMarkerPublish(source, op.Topic, op.Partition, &marker) != "" {
			return nil
		}
		stable, err := view.CheckedLastStableOffset()
		proven = err == nil && op.Offset < stable && op.Offset-1 >= view.FirstOffset()
		return err
	})
	if err != nil || !proven {
		return
	}
	current, partition, err := ch.getTopicAndPartition(op.Topic, op.Partition)
	if err != nil || current != t || partition != p {
		return
	}
	now := current.Definition()
	if now.InstanceID != def.InstanceID || now.LifecycleEpoch != def.LifecycleEpoch || !ch.markerReplicaReady(*op, now) {
		return
	}
	op.Offset++
	op.MarkerIncluded = true
}

func markerOffsetRecord(view *topic.PartitionReadView, offset uint64) (types.Message, bool) {
	const maxRecordBytes = 64 << 10
	records, _, err := view.ReadMessagesBounded(offset, 1, maxRecordBytes, false)
	if err != nil || len(records) != 1 || records[0].Offset != offset {
		return types.Message{}, false
	}
	return records[0], true
}

// The transaction coordinator can be a follower of the source partition.
// A non-replica or recovering copy cannot certify the committed prefix.
func (ch *CommandHandler) markerReplicaReady(op transaction.OffsetOperation, def topic.Definition) bool {
	if !ch.Config.EnabledDistribution {
		return true
	}
	if !ch.isDistributed() {
		return false
	}
	f := ch.Cluster.RaftManager.GetFSM()
	if f == nil {
		return false
	}
	current, ok := f.GetTopicDefinition(op.Topic)
	if !ok || current.InstanceID != def.InstanceID || current.LifecycleEpoch != def.LifecycleEpoch {
		return false
	}
	meta := f.GetPartitionMetadata(fmt.Sprintf("%s-%d", op.Topic, op.Partition))
	return meta != nil && meta.CommittedHWMKnown && op.Offset < meta.CommittedHWM &&
		meta.LifecycleEpoch == def.LifecycleEpoch && len(meta.RecoveryReplicas) == 0 &&
		slices.Contains(meta.ISR, ch.Cluster.BrokerID()) && slices.Contains(meta.ISR, meta.Leader)
}
