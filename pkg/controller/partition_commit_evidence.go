package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/topic"
)

func (e clusterPartitionReplicationExecutor) reconfirmPartitionLocalCommit(task partitionReplicationTask) error {
	meta, _ := e.handler.Cluster.RaftManager.GetFSM().GetLeaderElectionState(task.topic, task.partition)
	if meta == nil || !meta.LocalCommit {
		return nil
	}
	return e.persistCommitEvidence(task.commitContext, task)
}

func (e clusterPartitionReplicationExecutor) persistCommitEvidence(ctx context.Context, task partitionReplicationTask) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ch := e.handler
	state := ch.Cluster.RaftManager.GetFSM()
	if !state.HasPartitionCommitStore() {
		return nil
	}
	meta, definition := state.GetLeaderElectionState(task.topic, task.partition)
	if definition == nil || definition.InstanceID == "" {
		return nil
	}
	if meta == nil || meta.Leader != task.snapshot.Leader || meta.LeaderEpoch != task.snapshot.LeaderEpoch ||
		meta.LifecycleEpoch != task.snapshot.LifecycleEpoch || meta.ISRRevision != task.snapshot.ISRRevision {
		return partitioncommit.ErrFenced
	}

	ctx, cancel := context.WithTimeout(ctx, DefaultFSMApplyTimeout)
	defer cancel()
	key := partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: task.partition}
	start := task.partitionRef.GetFirstOffset()
	if meta.LocalCommit {
		saved, err := state.ReadLocalCommitEvidence(key)
		if err != nil {
			return err
		}
		if start > saved.Boundary.End {
			return partitioncommit.ErrRetiredPrefix
		}
		start = max(start, saved.Boundary.Start)
	}
	request := partitioncommit.WitnessRequest{
		Topic:       task.topic,
		Partition:   key,
		Leader:      task.snapshot.Leader,
		LocalCommit: meta.LocalCommit,
		Evidence:    partitioncommit.Evidence{Generation: fsm.PartitionCommitGeneration(meta)},
	}
	certify := func(start uint64) error {
		boundary, _, err := partitioncommit.ReadAppendedBoundary(ctx, task.partitionRef, start, task.commitHWM)
		if err != nil {
			return err
		}
		request.Evidence.Boundary = boundary
		return ch.replicateCommitEvidence(ctx, state, task, request)
	}
	err := certify(start)
	var retired *partitioncommit.RetiredPrefixError
	if !meta.LocalCommit || !errors.As(err, &retired) || retired.FirstOffset <= start ||
		retired.FirstOffset > min(task.partitionRef.GetHWM(), task.commitHWM) {
		return err
	}
	// A follower might independently retire a segment while the leader's
	// cached proof is current. Retry against the reported committed floor
	// and require matching evidence from the same ISR before ACK.
	return certify(retired.FirstOffset)
}

func (ch *CommandHandler) replicateCommitEvidence(ctx context.Context, state *fsm.BrokerFSM, task partitionReplicationTask, request partitioncommit.WitnessRequest) error {
	var peers []fsm.BrokerInfo
	for _, member := range task.snapshot.ISR {
		broker := state.GetBroker(member)
		if broker == nil {
			return partitioncommit.ErrFenced
		}
		if member == ch.Cluster.BrokerID() {
			if broker.IncarnationID != ch.Cluster.BrokerIncarnationID() {
				return partitioncommit.ErrFenced
			}
			request.Target = partitioncommit.Replica{ID: member, Incarnation: broker.IncarnationID}
			if _, err := state.RecordCommitEvidence(ctx, task.topic, task.partitionRef, request); err != nil {
				return err
			}
		} else if (!request.LocalCommit && broker.PartitionCommitEvidence) || (request.LocalCommit && broker.PartitionLocalCommit) {
			peers = append(peers, *broker)
		} else if request.LocalCommit {
			return partitioncommit.ErrFenced
		}
	}
	var installs sync.WaitGroup
	failures := make(chan error, len(peers))
	for _, peer := range peers {
		installs.Go(func() {
			message := request
			message.Target = partitioncommit.Replica{ID: peer.ID, Incarnation: peer.IncarnationID}
			if err := ch.Cluster.ForwardCommitEvidence(ctx, peer.Addr, message); err != nil {
				failures <- err
			}
		})
	}
	installs.Wait()
	close(failures)
	var firstFailure error
	var retainedStart uint64
	for err := range failures {
		var retired *partitioncommit.RetiredPrefixError
		if errors.As(err, &retired) {
			retainedStart = max(retainedStart, retired.FirstOffset)
		} else if firstFailure == nil {
			firstFailure = err
		}
	}
	if firstFailure != nil {
		return errors.Join(partitioncommit.ErrCommitUncertain, firstFailure)
	}
	if retainedStart != 0 {
		return errors.Join(partitioncommit.ErrCommitUncertain, &partitioncommit.RetiredPrefixError{FirstOffset: retainedStart})
	}
	return ctx.Err()
}

func (ch *CommandHandler) handleReplicateCommitEvidence(command string, client *ClientContext) string {
	var request partitioncommit.WitnessRequest
	if err := json.Unmarshal([]byte(commandPayload(command)), &request); err != nil || request.Topic == "" ||
		request.Partition.ID < 0 || request.Partition.TopicInstanceID == "" || request.Target.Incarnation == "" {
		return "ERROR: invalid_commit_evidence"
	}
	if !ch.isDistributed() || ch.Cluster == nil || ch.Cluster.RaftManager == nil ||
		request.Target.ID != ch.Cluster.BrokerID() || request.Target.Incarnation != ch.Cluster.BrokerIncarnationID() {
		return "ERROR: commit_evidence_fenced"
	}
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil || !state.HasPartitionCommitStore() {
		return "ERROR: commit_evidence_unavailable"
	}
	local := ch.TopicManager.GetTopic(request.Topic)
	if local == nil || local.InstanceID != request.Partition.TopicInstanceID {
		return "ERROR: commit_evidence_fenced"
	}
	p, err := local.GetPartition(request.Partition.ID)
	if err != nil {
		return "ERROR: commit_evidence_fenced"
	}

	ctx, cancel := context.WithTimeout(client.RequestContext(), DefaultFSMApplyTimeout)
	defer cancel()
	if request.Recovery != nil {
		lock := ch.partitionWriteLock(request.Topic, p.ID())
		if err := lock.LockContext(ctx); err != nil {
			return "ERROR: commit_evidence_authority_pending"
		}
		defer lock.Unlock()
	}
	if request.Recovery == nil || request.Recovery.Operation == partitioncommit.RecoveryFetch {
		release, err := p.BeginReplicationMutationContext(ctx)
		if err != nil {
			return "ERROR: commit_evidence_authority_pending"
		}
		defer release()
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if request.Recovery != nil {
			var result partitioncommit.RecoveryReply
			result, err = handleCommitRecovery(ctx, state, p, request)
			if err == nil {
				payload, encodeErr := json.Marshal(result)
				if encodeErr != nil {
					return "ERROR: commit_evidence_failed"
				}
				return string(payload)
			}
		} else {
			_, err = state.RecordCommitEvidence(ctx, request.Topic, p, request)
			if err == nil {
				return "OK"
			}
		}
		var retired *partitioncommit.RetiredPrefixError
		if errors.As(err, &retired) {
			return fmt.Sprintf("ERROR: %s first_offset=%d", protocol.CommitEvidencePrefixRetired, retired.FirstOffset)
		}
		if !errors.Is(err, partitioncommit.ErrAuthorityPending) {
			return fmt.Sprintf("ERROR: commit_evidence_failed reason=%q", err.Error())
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return "ERROR: commit_evidence_authority_pending"
		}
	}
}

type verifiedPartitionCommit struct {
	partition  *topic.Partition
	generation partitioncommit.Generation
	content    disk.ContentGeneration
}

func (ch *CommandHandler) verifyPartitionCommitReadLeadership(ctx context.Context, name string, p *topic.Partition) error {
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return nil
	}
	meta, _ := state.GetLeaderElectionState(name, p.ID())
	if meta == nil || !meta.LocalCommit {
		return nil
	}
	if meta.Leader != ch.Cluster.BrokerID() {
		return partitioncommit.ErrFenced
	}
	key := fmt.Sprintf("%s-%d", name, p.ID())
	if cached, ok := ch.verifiedPartitionCommits.Load(key); ok {
		verified := cached.(verifiedPartitionCommit)
		if _, pending := p.PendingPartitionCommitState(); !pending && verified.partition == p &&
			verified.generation == fsm.PartitionCommitGeneration(meta) &&
			p.CheckReplicaContentGeneration(ctx, verified.content) == nil {
			return nil
		}
	}
	lock := ch.partitionWriteLock(name, p.ID())
	if err := lock.LockContext(ctx); err != nil {
		return err
	}
	defer lock.Unlock()
	return ch.verifyPartitionCommitLeadership(ctx, name, p)
}

// The caller owns the partition write lock, including while pulling a suffix
// into a newly elected leader. Older queued writes cannot overtake repair.
func (ch *CommandHandler) verifyPartitionCommitLeadership(ctx context.Context, name string, p *topic.Partition) error {
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return nil
	}
	meta, definition := state.GetLeaderElectionState(name, p.ID())
	if meta == nil || !meta.LocalCommit {
		return nil
	}
	if meta.Leader != ch.Cluster.BrokerID() {
		return clusterController.ErrPartitionLeaderFenced
	}
	key := fmt.Sprintf("%s-%d", name, p.ID())
	content, err := p.CaptureReplicaContentGeneration(ctx)
	if err != nil {
		return err
	}
	current := verifiedPartitionCommit{partition: p, generation: fsm.PartitionCommitGeneration(meta), content: content}
	pending, hasPending := p.PendingPartitionCommitState()
	if verified, ok := ch.verifiedPartitionCommits.Load(key); ok && verified == current && !hasPending {
		return nil
	}
	if definition == nil {
		return partitioncommit.ErrFenced
	}
	snapshot, err := ch.Cluster.GetPartitionReplicationSnapshot(name, p.ID())
	if err != nil {
		return err
	}
	if snapshot.LeaderEpoch != meta.LeaderEpoch || snapshot.LifecycleEpoch != meta.LifecycleEpoch || snapshot.ISRRevision != meta.ISRRevision {
		return clusterController.ErrPartitionLeaderFenced
	}
	verifiedEvidence, err := ch.recoverPartitionCommitBoundary(ctx, state, name, p, meta, definition, snapshot)
	if err != nil {
		return err
	}
	checkLeadership := func() error {
		latest, _ := state.GetLeaderElectionState(name, p.ID())
		if latest == nil || !latest.LocalCommit || latest.Leader != meta.Leader || fsm.PartitionCommitGeneration(latest) != current.generation {
			return clusterController.ErrPartitionLeaderFenced
		}
		return nil
	}
	if err := checkLeadership(); err != nil {
		return err
	}
	if err := p.ApplyReplicaHWM(verifiedEvidence.Boundary.End); err != nil {
		return err
	}
	if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
		return err
	}
	if err := checkLeadership(); err != nil {
		return err
	}
	// Only the current ISR's exact certified cut can release the marker.
	// Preserve unresolved tails and let CompletePendingPartitionCommit
	// compare the marker and final position without truncating anything.
	if hasPending && pending.Leader == snapshot.Leader && pending.LeaderEpoch == snapshot.LeaderEpoch &&
		pending.LifecycleEpoch == snapshot.LifecycleEpoch && pending.PartitionCount == snapshot.PartitionCount &&
		verifiedEvidence.Boundary.End >= pending.TargetHWM && p.NextOffset() == verifiedEvidence.Boundary.End {
		if err := p.CompletePendingPartitionCommit(pending, verifiedEvidence.Boundary.End); err != nil {
			return err
		}
	}
	ch.verifiedPartitionCommits.Store(key, current)
	return nil
}
