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
	"github.com/cursus-io/cursus/pkg/topic"
)

func (e clusterPartitionReplicationExecutor) reconfirmPartitionLocalCommit(task partitionReplicationTask) error {
	meta, _ := e.handler.Cluster.RaftManager.GetFSM().GetLeaderElectionState(task.topic, task.partition)
	if meta == nil || !meta.LocalCommit {
		return nil
	}
	return e.persistCommitEvidence(task.commitContext, task, false)
}

func (e clusterPartitionReplicationExecutor) persistCommitEvidence(ctx context.Context, task partitionReplicationTask, exact bool) error {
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
	start := task.partitionRef.GetFirstOffset()
	boundary, _, err := partitioncommit.ReadAppendedBoundary(ctx, task.partitionRef, start, task.commitHWM)
	if err != nil {
		return err
	}
	request := partitioncommit.WitnessRequest{
		Topic:        task.topic,
		Partition:    partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: task.partition},
		Leader:       task.snapshot.Leader,
		LocalCommit:  meta.LocalCommit,
		RequireExact: exact,
		Evidence:     partitioncommit.Evidence{Generation: fsm.PartitionCommitGeneration(meta), Boundary: boundary},
	}
	return ch.replicateCommitEvidence(ctx, state, task, request)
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
	for err := range failures {
		return errors.Join(partitioncommit.ErrCommitUncertain, err)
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
	release, err := p.BeginReplicationMutationContext(ctx)
	if err != nil {
		return "ERROR: commit_evidence_authority_pending"
	}
	defer release()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err = state.RecordCommitEvidence(ctx, request.Topic, p, request)
		if err == nil {
			return "OK"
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

func (ch *CommandHandler) verifyPartitionCommitLeadership(ctx context.Context, name string, p *topic.Partition) error {
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return nil
	}
	meta, _ := state.GetLeaderElectionState(name, p.ID())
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
	verifiedEvidence, err := state.VerifyLocalCommitEvidence(ctx, name, p)
	if err != nil {
		return err
	}
	// A receipt may have survived an interrupted commit on only some
	// replicas. Certify the recovered boundary with the current ISR before
	// serving reads or writes in this process and generation.
	snapshot, err := ch.Cluster.GetPartitionReplicationSnapshot(name, p.ID())
	if err != nil {
		return err
	}
	if snapshot.LeaderEpoch != meta.LeaderEpoch || snapshot.LifecycleEpoch != meta.LifecycleEpoch || snapshot.ISRRevision != meta.ISRRevision {
		return clusterController.ErrPartitionLeaderFenced
	}
	executor := clusterPartitionReplicationExecutor{handler: ch}
	if err := executor.persistCommitEvidence(ctx, partitionReplicationTask{
		topic: name, partition: p.ID(), partitionRef: p, snapshot: snapshot, commitHWM: verifiedEvidence.Boundary.End,
	}, true); err != nil {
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
