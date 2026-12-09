package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	clustercontroller "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
)

const partitionLocalISRReadmitCommand = "PARTITION_LOCAL_ISR_READMIT"

func (ch *CommandHandler) handlePartitionLocalReadmission(command string, client *ClientContext) string {
	var cmd fsm.PartitionLocalReadmission
	if err := json.Unmarshal([]byte(commandPayload(command)), &cmd); err != nil || cmd.Topic == "" || cmd.Partition < 0 ||
		cmd.Target.ID == "" || cmd.Target.Incarnation == "" || !ch.isDistributed() || ch.Cluster == nil || ch.Cluster.RaftManager == nil {
		return "ERROR: invalid_partition_readmission"
	}
	ctx, cancel := context.WithTimeout(client.RequestContext(), DefaultFSMApplyTimeout)
	defer cancel()
	if err := ch.readmitPartitionReplica(ctx, cmd); err != nil {
		return fmt.Sprintf("ERROR: partition_readmission_failed reason=%q", err.Error())
	}
	return "OK"
}

func (ch *CommandHandler) readmitPartitionReplica(ctx context.Context, cmd fsm.PartitionLocalReadmission) error {
	key := fmt.Sprintf("%s-%d", cmd.Topic, cmd.Partition)
	lock := ch.partitionWriteLock(cmd.Topic, cmd.Partition)
	if err := lock.LockContext(ctx); err != nil {
		return err
	}
	defer lock.Unlock()

	if err := ch.settlePartitionReadmission(ctx, cmd.Topic, cmd.Partition); err != nil {
		return err
	}
	state := ch.Cluster.RaftManager.GetFSM()
	meta, definition := state.GetLeaderElectionState(cmd.Topic, cmd.Partition)
	sourceID := ch.Cluster.BrokerID()
	if meta == nil || definition == nil || !meta.LocalCommit || meta.Leader != sourceID ||
		fsm.PartitionCommitGeneration(meta) != cmd.Generation || !containsReplica(meta.ISR, sourceID) ||
		!containsReplica(meta.Replicas, cmd.Target.ID) || containsReplica(meta.ISR, cmd.Target.ID) {
		return clustercontroller.ErrPartitionLeaderFenced
	}
	source, target := state.GetBroker(sourceID), state.GetBroker(cmd.Target.ID)
	if source == nil || target == nil || source.Status != "active" || target.Status != "active" ||
		!source.PartitionLocalReadmission || !target.PartitionLocalReadmission ||
		source.IncarnationID != ch.Cluster.BrokerIncarnationID() || target.IncarnationID != cmd.Target.Incarnation {
		return partitioncommit.ErrFenced
	}
	local := ch.TopicManager.GetTopic(cmd.Topic)
	if local == nil || local.InstanceID != definition.InstanceID {
		return partitioncommit.ErrFenced
	}
	p, err := local.GetPartition(cmd.Partition)
	if err != nil {
		return err
	}
	if err := ch.verifyPartitionCommitLeadership(ctx, cmd.Topic, p); err != nil {
		return err
	}
	if p.RecoveryError() != nil || p.GetHWM() != cmd.HWM || p.NextOffset() != cmd.HWM {
		return fmt.Errorf("partition leader boundary changed during catch-up")
	}
	partitionKey := partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: cmd.Partition}
	saved, err := state.ReadLocalCommitEvidence(partitionKey)
	if err != nil {
		return err
	}
	if saved.Generation != cmd.Generation || saved.Boundary.End != cmd.HWM {
		return partitioncommit.ErrFenced
	}
	cut, content, err := partitioncommit.ReadAppendedBoundary(ctx, p, saved.Boundary.Start, cmd.HWM)
	if err != nil {
		return err
	}
	if cut != saved.Boundary {
		return partitioncommit.ErrConflict
	}
	cmd.Source = partitioncommit.Replica{ID: sourceID, Incarnation: source.IncarnationID}
	cmd.InstanceID = definition.InstanceID
	cmd.Cancel = false
	if err := ch.Cluster.ForwardCommitEvidence(ctx, target.Addr, partitioncommit.WitnessRequest{
		Topic: cmd.Topic, Partition: partitionKey,
		Leader: sourceID, SourceIncarnation: cmd.Source.Incarnation, LocalCommit: true, Readmission: true, Target: cmd.Target,
		Evidence: partitioncommit.Evidence{Generation: cmd.Generation, Boundary: cut},
	}); err != nil {
		return err
	}
	if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
		return err
	}

	// A remote Raft leader can apply the command after the RPC times out.
	// Keep later writes behind this gate until local metadata invalidates the
	// old revision. If this process restarts, registration fences its command
	// before the replacement can acknowledge a write.
	ch.pendingISRReadmissions.Store(key, cmd)
	if outcome, err := ch.applyPartitionReadmission(ctx, cmd); err != nil {
		if outcome.rollbackSafe() {
			ch.pendingISRReadmissions.Delete(key)
		}
		return err
	}
	return ch.awaitPartitionReadmissionRevision(ctx, key, cmd)
}

func (ch *CommandHandler) applyPartitionReadmission(ctx context.Context, cmd fsm.PartitionLocalReadmission) (raftApplyOutcome, error) {
	_, outcome, err := ch.applyViaLeaderContextWithOutcome(ctx, partitionLocalISRReadmitCommand, map[string]interface{}{
		"Topic": cmd.Topic, "Partition": cmd.Partition, "InstanceID": cmd.InstanceID, "Generation": cmd.Generation,
		"Source": cmd.Source, "Target": cmd.Target, "HWM": cmd.HWM, "Cancel": cmd.Cancel,
	})
	return outcome, err
}

// Caller holds the partition's write lock. A cancellation advances the
// revision, fencing a delayed admission without depending on the target.
func (ch *CommandHandler) settlePartitionReadmission(ctx context.Context, name string, id int) error {
	key := fmt.Sprintf("%s-%d", name, id)
	value, pending := ch.pendingISRReadmissions.Load(key)
	if !pending {
		return nil
	}
	cmd := value.(fsm.PartitionLocalReadmission)
	meta, _ := ch.Cluster.RaftManager.GetFSM().GetLeaderElectionState(name, id)
	if meta != nil && (meta.Leader != cmd.Source.ID || fsm.PartitionCommitGeneration(meta) != cmd.Generation) {
		ch.pendingISRReadmissions.Delete(key)
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, DefaultFSMApplyTimeout)
	defer cancel()
	cmd.Cancel = true
	if _, err := ch.applyPartitionReadmission(ctx, cmd); err != nil {
		// An admission racing the cancellation can win before the local FSM
		// has applied it. Check the revision before allowing another write.
		if meta, _ := ch.Cluster.RaftManager.GetFSM().GetLeaderElectionState(name, id); meta == nil || fsm.PartitionCommitGeneration(meta) == cmd.Generation {
			return fmt.Errorf("partition readmission outcome pending: %w", err)
		}
	}
	return ch.awaitPartitionReadmissionRevision(ctx, key, cmd)
}

func (ch *CommandHandler) awaitPartitionReadmissionRevision(ctx context.Context, key string, cmd fsm.PartitionLocalReadmission) error {
	state := ch.Cluster.RaftManager.GetFSM()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		meta, _ := state.GetLeaderElectionState(cmd.Topic, cmd.Partition)
		if meta != nil && (meta.Leader != cmd.Source.ID || fsm.PartitionCommitGeneration(meta) != cmd.Generation) {
			ch.pendingISRReadmissions.Delete(key)
			if cmd.Cancel || containsReplica(meta.ISR, cmd.Target.ID) {
				return nil
			}
			return clustercontroller.ErrPartitionLeaderFenced
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
