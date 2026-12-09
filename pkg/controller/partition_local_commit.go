package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
)

// usePartitionLocalCommit keeps control-plane changes under Raft. Once a
// partition switches authority, a local configuration change cannot put its
// batches back on the legacy Raft commit path.
func (e clusterPartitionReplicationExecutor) usePartitionLocalCommit(task partitionReplicationTask) bool {
	ch := e.handler
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return false
	}
	meta, definition := state.GetLeaderElectionState(task.topic, task.partition)
	if meta == nil {
		return false
	}
	if meta.LocalCommit {
		return true
	}
	if !ch.Config.PartitionLocalCommits || !state.PartitionLocalCommitReady() || definition == nil ||
		definition.InstanceID == "" || definition.EventSourcing || strings.HasPrefix(task.topic, "__") ||
		config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) ||
		len(meta.RecoveryReplicas) != 0 || len(meta.ISR) == 0 || len(meta.Replicas) != definition.ReplicationFactor ||
		!sameBrokerSet(meta.Replicas, meta.ISR) {
		return false
	}
	configuration := ch.Cluster.RaftManager.GetConfiguration()
	if configuration == nil || configuration.Error() != nil {
		return false
	}
	servers := configuration.Configuration().Servers
	ids := make([]string, 0, len(servers))
	for _, server := range servers {
		ids = append(ids, string(server.ID))
	}
	_, err := state.PartitionCommitActivationMembers(ids)
	return err == nil
}

func (e clusterPartitionReplicationExecutor) commitPartitionLocally(task partitionReplicationTask) (partitionCommitResult, error) {
	result := partitionCommitResult{hwm: task.commitHWM}
	ctx := task.commitContext
	if ctx == nil {
		ctx = context.Background()
	}
	ch := e.handler
	state := ch.Cluster.RaftManager.GetFSM()
	if !state.HasPartitionCommitStore() {
		return result, partitioncommit.ErrUnknown
	}
	meta, definition := state.GetLeaderElectionState(task.topic, task.partition)
	if meta == nil || definition == nil || meta.Leader != task.snapshot.Leader ||
		meta.LeaderEpoch != task.snapshot.LeaderEpoch || meta.LifecycleEpoch != task.snapshot.LifecycleEpoch ||
		meta.ISRRevision != task.snapshot.ISRRevision {
		return result, clusterController.ErrPartitionLeaderFenced
	}

	if !meta.LocalCommit {
		// Seed the last Raft-authorized boundary on every eligible successor
		// before making the one-way authority change for this partition.
		isr := make([]partitioncommit.Replica, 0, len(meta.ISR))
		for _, id := range meta.ISR {
			broker := state.GetBroker(id)
			if broker == nil || broker.IncarnationID == "" {
				return result, partitioncommit.ErrFenced
			}
			isr = append(isr, partitioncommit.Replica{ID: id, Incarnation: broker.IncarnationID})
		}
		seed := task
		seed.commitHWM = meta.CommittedHWM
		if err := e.persistCommitEvidence(ctx, seed); err != nil {
			return result, err
		}
		activationCtx, cancel := context.WithTimeout(ctx, DefaultFSMApplyTimeout)
		defer cancel()
		_, err := ch.applyViaLeaderContext(activationCtx, "PARTITION_LOCAL_COMMIT_ACTIVATE", map[string]interface{}{
			"Topic":        task.topic,
			"Partition":    task.partition,
			"InstanceID":   definition.InstanceID,
			"Leader":       meta.Leader,
			"Generation":   fsm.PartitionCommitGeneration(meta),
			"CommittedHWM": meta.CommittedHWM,
			"ISR":          isr,
		})
		if err != nil {
			return result, err
		}
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			applied, _ := state.GetLeaderElectionState(task.topic, task.partition)
			if applied != nil && applied.LocalCommit {
				if applied.Leader != meta.Leader || applied.LeaderEpoch != meta.LeaderEpoch ||
					applied.LifecycleEpoch != meta.LifecycleEpoch || !sameBrokerSet(applied.ISR, meta.ISR) {
					return result, partitioncommit.ErrFenced
				}
				for _, member := range isr {
					b := state.GetBroker(member.ID)
					if b == nil || b.IncarnationID != member.Incarnation {
						return result, partitioncommit.ErrFenced
					}
				}
				task.snapshot.ISRRevision = applied.ISRRevision
				break
			}
			select {
			case <-ticker.C:
			case <-activationCtx.Done():
				return result, fmt.Errorf("partition commit activation did not apply locally: %w", activationCtx.Err())
			}
		}
	}
	if err := e.persistCommitEvidence(ctx, task); err != nil {
		return result, err
	}
	result.accepted = true
	if err := task.partitionRef.ApplyReplicaHWM(task.commitHWM); err != nil {
		return result, err
	}
	return result, nil
}
