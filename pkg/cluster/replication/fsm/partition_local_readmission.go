package fsm

import (
	"fmt"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
)

// PartitionLocalReadmission changes membership, leaving the per-batch HWM
// with the partition. The current leader drains writes and obtains durable
// evidence from the returning process before submitting this compare-and-set.
type PartitionLocalReadmission struct {
	ReqID      string `json:"req_id,omitempty"`
	Topic      string
	Partition  int
	InstanceID string
	Generation partitioncommit.Generation
	Source     partitioncommit.Replica
	Target     partitioncommit.Replica
	HWM        uint64
	Cancel     bool
}

func (f *BrokerFSM) applyPartitionLocalReadmission(data string) interface{} {
	var cmd PartitionLocalReadmission
	if err := decodeStrictJSON([]byte(data), &cmd); err != nil {
		return fmt.Errorf("decode partition-local readmission: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	meta := f.partitionMetadata[fmt.Sprintf("%s-%d", cmd.Topic, cmd.Partition)]
	definition, source := f.topicState[cmd.Topic], f.brokers[cmd.Source.ID]
	if meta == nil || !meta.LocalCommit || definition == nil || cmd.InstanceID == "" || definition.InstanceID != cmd.InstanceID ||
		meta.Leader != cmd.Source.ID || PartitionCommitGeneration(meta) != cmd.Generation ||
		source == nil || !source.PartitionLocalReadmission || source.Status != "active" ||
		cmd.Source.Incarnation == "" || source.IncarnationID != cmd.Source.Incarnation ||
		!containsString(meta.ISR, cmd.Source.ID) {
		return ErrPartitionCommitFenced
	}
	for _, broker := range f.brokers {
		if broker != nil && !broker.PartitionLocalReadmission {
			return ErrUnsupportedRecoveryProtocol
		}
	}
	if cmd.Cancel {
		meta.LocalISRChanged = true
		// Invalidate any delayed admission submitted under this revision.
		meta.bumpISRRevision()
		return nil
	}
	target := f.brokers[cmd.Target.ID]
	if target == nil || !target.PartitionLocalReadmission || target.Status != "active" || cmd.Target.Incarnation == "" ||
		target.IncarnationID != cmd.Target.Incarnation || !containsString(meta.Replicas, cmd.Target.ID) ||
		containsString(meta.ISR, cmd.Target.ID) || cmd.HWM < meta.CommittedHWM {
		return ErrPartitionCommitFenced
	}
	next := make([]string, 0, len(meta.ISR)+1)
	for _, broker := range meta.Replicas {
		if broker == cmd.Target.ID || containsString(meta.ISR, broker) {
			next = append(next, broker)
		}
	}
	meta.setISR(next)
	meta.RecoveryReplicas = removeString(meta.RecoveryReplicas, cmd.Target.ID)
	meta.LocalISRChanged = true
	return nil
}
