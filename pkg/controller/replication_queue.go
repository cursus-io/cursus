package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/ackpolicy"
	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

var errReplicationQueueClosed = errors.New("replication queue closed")

type partitionReplicationTask struct {
	commitContext   context.Context
	topic           string
	partition       int
	command         types.MessageCommand
	commitHWM       uint64
	ackMode         ackpolicy.Mode
	requiredISR     int
	duplicate       bool
	snapshot        clusterController.PartitionReplicationSnapshot
	partitionRef    *topic.Partition
	releaseMutation func()
	releaseWrite    func()
	result          chan error
}

type retryableReplicationStateError struct {
	message     string
	class       string
	currentISR  int
	requiredISR int
}

func (e *retryableReplicationStateError) Error() string { return e.message }

func (e *retryableReplicationStateError) Retryable() bool { return true }

func (e *retryableReplicationStateError) ReplicationErrorClass() string { return e.class }

func (e *retryableReplicationStateError) ReplicationErrorCode() string {
	if e.belowMinimumISR() {
		return "insufficient_in_sync_replicas"
	}
	return "replication_unavailable"
}

func (e *retryableReplicationStateError) belowMinimumISR() bool {
	return e != nil && e.requiredISR > 0 && e.currentISR < e.requiredISR
}

type partitionReplicationExecutor interface {
	Snapshot(topic string, partition int) (clusterController.PartitionReplicationSnapshot, error)
	ReplicateISR(ctx context.Context, task partitionReplicationTask, snapshot clusterController.PartitionReplicationSnapshot) error
	RecoverReplicaDivergence(task partitionReplicationTask, cause error) (replicaRecoveryResult, error)
	Commit(task partitionReplicationTask) (partitionCommitResult, error)
}

type replicaRecoveryResult struct {
	resolved            bool
	authoritativeHWM    uint64
	hasAuthoritativeHWM bool
	waitForReplica      string
}

type partitionCommitResult struct {
	accepted bool
	hwm      uint64
}

type clusterPartitionReplicationExecutor struct {
	handler *CommandHandler
}

func (e clusterPartitionReplicationExecutor) Snapshot(topicName string, partition int) (clusterController.PartitionReplicationSnapshot, error) {
	return e.handler.Cluster.GetPartitionReplicationSnapshot(topicName, partition)
}

func (e clusterPartitionReplicationExecutor) ReplicateISR(ctx context.Context, task partitionReplicationTask, snapshot clusterController.PartitionReplicationSnapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.handler.Cluster.ReplicateToISR(task.topic, task.partition, task.command, snapshot)
}

func (e clusterPartitionReplicationExecutor) RecoverReplicaDivergence(task partitionReplicationTask, cause error) (replicaRecoveryResult, error) {
	var divergence interface {
		ReplicationErrorCode() string
		ReplicaBrokerID() string
	}
	if !errors.As(cause, &divergence) || !replicaDivergenceError(cause) || divergence.ReplicaBrokerID() == "" {
		return replicaRecoveryResult{}, cause
	}
	metadata := e.handler.Cluster.RaftManager.GetFSM().GetPartitionMetadata(fmt.Sprintf("%s-%d", task.topic, task.partition))
	if metadata == nil || !metadata.CommittedHWMKnown {
		return replicaRecoveryResult{resolved: true}, fmt.Errorf("authoritative committed HWM unavailable before replica quarantine")
	}
	committedHWM := metadata.CommittedHWM
	if metadata.LocalCommit {
		if task.partitionRef == nil {
			return replicaRecoveryResult{resolved: true}, fmt.Errorf("local partition unavailable before replica quarantine")
		}
		committedHWM = task.partitionRef.GetHWM()
	}
	quarantine := map[string]interface{}{
		"topic": task.topic, "partition": task.partition, "broker_id": divergence.ReplicaBrokerID(),
		"leader": task.snapshot.Leader, "leader_epoch": task.snapshot.LeaderEpoch,
		"lifecycle_epoch": task.snapshot.LifecycleEpoch, "committed_hwm": committedHWM,
		"expected_isr": append([]string(nil), metadata.ISR...), "expected_replicas": append([]string(nil), metadata.Replicas...),
	}
	if metadata.LocalCommit {
		quarantine["expected_isr_revision"] = metadata.ISRRevision
	}
	_, err := e.handler.applyViaLeader("ISR_QUARANTINE", quarantine)
	if err != nil {
		return replicaRecoveryResult{resolved: true}, fmt.Errorf("quarantine divergent replica %s: %w", divergence.ReplicaBrokerID(), err)
	}
	key := fmt.Sprintf("%s-%d", task.topic, task.partition)
	deadline := time.Now().Add(DefaultFSMApplyTimeout)
	for {
		metadata = e.handler.Cluster.RaftManager.GetFSM().GetPartitionMetadata(key)
		if metadata != nil && metadata.Leader == task.snapshot.Leader && metadata.LeaderEpoch == task.snapshot.LeaderEpoch &&
			metadata.LifecycleEpoch == task.snapshot.LifecycleEpoch && containsReplica(metadata.RecoveryReplicas, divergence.ReplicaBrokerID()) &&
			!containsReplica(metadata.ISR, divergence.ReplicaBrokerID()) {
			break
		}
		if !time.Now().Before(deadline) {
			return replicaRecoveryResult{resolved: true}, fmt.Errorf("local Raft state did not apply replica quarantine for %s before recovery decision", divergence.ReplicaBrokerID())
		}
		time.Sleep(5 * time.Millisecond)
	}
	current, err := e.Snapshot(task.topic, task.partition)
	if err != nil {
		return replicaRecoveryResult{resolved: true}, err
	}
	metadata = e.handler.Cluster.RaftManager.GetFSM().GetPartitionMetadata(key)
	if metadata == nil || !metadata.CommittedHWMKnown {
		return replicaRecoveryResult{resolved: true}, fmt.Errorf("authoritative committed HWM unavailable after replica quarantine")
	}
	if !metadata.LocalCommit {
		committedHWM = metadata.CommittedHWM
	}
	if committedHWM >= task.commitHWM {
		if task.partitionRef == nil {
			return replicaRecoveryResult{resolved: true}, fmt.Errorf("local partition unavailable after replica quarantine")
		}
		return replicaRecoveryResult{
			resolved: true, authoritativeHWM: committedHWM, hasAuthoritativeHWM: true,
		}, nil
	}
	// The local path can commit to the surviving ISR. Readmission requires
	// repairing the old replica against that ISR's current published boundary.
	if divergence.ReplicationErrorCode() == "replica_offset_conflict" && !metadata.LocalCommit {
		metrics.ReplicationRetries.WithLabelValues(task.topic, string(task.ackMode), "replica_offset_conflict").Inc()
		util.Warn("partition replica quarantined after offset conflict topic=%s partition=%d broker=%s committed_hwm=%d ack_mode=%s", task.topic, task.partition, divergence.ReplicaBrokerID(), metadata.CommittedHWM, task.ackMode)
		// Unlike a missing range, a conflicting tail cannot be repaired after
		// this append advances the committed boundary over it in the same
		// leader epoch. End this attempt at the authoritative HWM. New writes
		// remain fenced by RecoveryReplicas until catch-up verifies the prefix.
		if task.ackMode == ackpolicy.Leader {
			// Already acknowledged writes retain ownership and their local
			// tail until the conflicting replica has caught up at the old HWM.
			return replicaRecoveryResult{waitForReplica: divergence.ReplicaBrokerID()}, nil
		}
		return replicaRecoveryResult{resolved: true}, fmt.Errorf("replica offset conflict quarantined; retry after catch-up: %w", cause)
	}
	if task.ackMode == ackpolicy.All && len(current.ISR) < task.requiredISR {
		return replicaRecoveryResult{resolved: true}, &retryableReplicationStateError{
			message:     fmt.Sprintf("insufficient in-sync replicas after replica quarantine: got %d, want minISR %d", len(current.ISR), task.requiredISR),
			class:       "insufficient_isr",
			currentISR:  len(current.ISR),
			requiredISR: task.requiredISR,
		}
	}
	return replicaRecoveryResult{}, nil
}

func (e clusterPartitionReplicationExecutor) Commit(task partitionReplicationTask) (partitionCommitResult, error) {
	if e.usePartitionLocalCommit(task) {
		return e.commitPartitionLocally(task)
	}
	result := partitionCommitResult{hwm: task.commitHWM}
	if err := e.handler.commitPartitionHWMAtEpoch(
		task.topic,
		task.partition,
		task.commitHWM,
		task.snapshot.Leader,
		task.snapshot.LeaderEpoch,
		task.snapshot.LifecycleEpoch,
		task.command.ConsumerRoute,
	); err != nil {
		metadata := e.handler.Cluster.RaftManager.GetFSM().GetPartitionMetadata(fmt.Sprintf("%s-%d", task.topic, task.partition))
		result.accepted = metadata != nil && metadata.Leader == task.snapshot.Leader &&
			e.handler.Cluster.RaftManager.GetFSM().ValidateConsumerMetadataRoute(task.topic, task.partition, task.command.ConsumerRoute) == nil &&
			metadata.LeaderEpoch == task.snapshot.LeaderEpoch && metadata.LifecycleEpoch == task.snapshot.LifecycleEpoch &&
			metadata.CommittedHWMKnown && metadata.CommittedHWM >= task.commitHWM
		return result, err
	}
	result.accepted = true
	deadline := time.Now().Add(DefaultFSMApplyTimeout)
	key := fmt.Sprintf("%s-%d", task.topic, task.partition)
	for {
		metadata := e.handler.Cluster.RaftManager.GetFSM().GetPartitionMetadata(key)
		if metadata != nil && metadata.Leader == task.snapshot.Leader && metadata.LeaderEpoch == task.snapshot.LeaderEpoch &&
			metadata.LifecycleEpoch == task.snapshot.LifecycleEpoch && metadata.CommittedHWMKnown && metadata.CommittedHWM >= task.commitHWM {
			break
		}
		if !time.Now().Before(deadline) {
			return result, fmt.Errorf("local Raft state did not apply committed HWM %d before replication ownership release", task.commitHWM)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := task.partitionRef.ApplyReplicaHWM(task.commitHWM); err != nil {
		return result, fmt.Errorf("apply local commit watermark: %w", err)
	}
	task.partitionRef.FlushOnAck()
	return result, nil
}

type partitionReplicationCoordinator struct {
	ctx                    context.Context
	cancel                 context.CancelFunc
	reserveCtx             context.Context
	cancelReserves         context.CancelFunc
	capacity               int
	executor               partitionReplicationExecutor
	uncertainCommitTimeout time.Duration
	mu                     sync.Mutex
	closed                 bool
	lanes                  map[string]*partitionReplicationLane
	submissions            sync.WaitGroup
	workers                sync.WaitGroup
}

type partitionReplicationLane struct {
	owner *partitionReplicationCoordinator
	queue chan partitionReplicationTask
	slots chan struct{}
}

type partitionReplicationReservation struct {
	lane *partitionReplicationLane
	once sync.Once
}

func newPartitionReplicationCoordinator(capacity int, executor partitionReplicationExecutor) *partitionReplicationCoordinator {
	if capacity <= 0 {
		capacity = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	reserveCtx, cancelReserves := context.WithCancel(context.Background())
	return &partitionReplicationCoordinator{
		ctx:                    ctx,
		cancel:                 cancel,
		reserveCtx:             reserveCtx,
		cancelReserves:         cancelReserves,
		capacity:               capacity,
		executor:               executor,
		uncertainCommitTimeout: DefaultFSMApplyTimeout,
		lanes:                  make(map[string]*partitionReplicationLane),
	}
}

func (c *partitionReplicationCoordinator) reserve(ctx context.Context, topicName string, partition int) (*partitionReplicationReservation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errReplicationQueueClosed
	}
	key := fmt.Sprintf("%s-%d", topicName, partition)
	lane := c.lanes[key]
	if lane == nil {
		lane = &partitionReplicationLane{
			owner: c,
			queue: make(chan partitionReplicationTask, c.capacity),
			slots: make(chan struct{}, c.capacity),
		}
		c.lanes[key] = lane
		c.workers.Add(1)
		go lane.run()
	}
	c.submissions.Add(1)
	c.mu.Unlock()

	select {
	case lane.slots <- struct{}{}:
		return &partitionReplicationReservation{lane: lane}, nil
	case <-ctx.Done():
		c.submissions.Done()
		return nil, ctx.Err()
	case <-c.reserveCtx.Done():
		c.submissions.Done()
		return nil, errReplicationQueueClosed
	}
}

func (r *partitionReplicationReservation) submit(task partitionReplicationTask) {
	r.once.Do(func() {
		r.lane.queue <- task
		r.lane.owner.submissions.Done()
	})
}

func (r *partitionReplicationReservation) release() {
	if r == nil || r.lane == nil {
		return
	}
	r.once.Do(func() {
		<-r.lane.slots
		r.lane.owner.submissions.Done()
	})
}

func (c *partitionReplicationCoordinator) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()
	c.cancelReserves()
	c.submissions.Wait()
	c.cancel()
	c.workers.Wait()
}

func (l *partitionReplicationLane) run() {
	defer l.owner.workers.Done()
	for {
		select {
		case task := <-l.queue:
			if l.owner.ctx.Err() != nil {
				completeReplicationTask(task, errReplicationQueueClosed)
				<-l.slots
				continue
			}
			l.process(task)
			<-l.slots
		case <-l.owner.ctx.Done():
			for {
				select {
				case task := <-l.queue:
					completeReplicationTask(task, errReplicationQueueClosed)
					<-l.slots
				default:
					return
				}
			}
		}
	}
}

// process replicates under the task's ownership fence and resolves its commit
// before completion; an uncertain outcome retains the tail for reconciliation.
func (l *partitionReplicationLane) process(task partitionReplicationTask) {
	task.commitContext = l.owner.ctx
	backoff := 25 * time.Millisecond
	failures := uint64(0)
	var transactionStateLagSince time.Time
	acknowledgedRecoveryPending := false
	var recoveringReplica string
	var pendingDivergenceCause error
	waitForRecoveryDecision := func(cause, pendingErr error) bool {
		if pendingErr == nil {
			pendingErr = errors.New("replica recovery decision has no authoritative committed HWM")
		}
		if task.partitionRef != nil {
			task.partitionRef.MarkReconciliationPending(pendingErr)
		}
		acknowledgedRecoveryPending = true
		failures++
		metrics.ReplicationRetries.WithLabelValues(task.topic, string(task.ackMode), "replica_offset_gap_recovery").Inc()
		if failures == 1 || failures&(failures-1) == 0 {
			util.Error("acknowledged partition replication awaiting replica recovery decision topic=%s partition=%d broker=%s attempt=%d error=%v", task.topic, task.partition, replicaErrorBrokerID(cause), failures, pendingErr)
		}
		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, time.Second)
			return true
		case <-l.owner.ctx.Done():
			completeReplicationTaskPreservingTail(task, errReplicationQueueClosed)
			return false
		}
	}
	for {
		if l.owner.ctx.Err() != nil {
			if acknowledgedRecoveryPending {
				completeReplicationTaskPreservingTail(task, errReplicationQueueClosed)
			} else {
				completeReplicationTask(task, errReplicationQueueClosed)
			}
			return
		}
		if pendingDivergenceCause != nil {
			recovery, recoveryErr := l.owner.executor.RecoverReplicaDivergence(task, pendingDivergenceCause)
			if recovery.waitForReplica != "" {
				recoveringReplica = recovery.waitForReplica
				pendingDivergenceCause = nil
				continue
			}
			if recovery.hasAuthoritativeHWM {
				completeReplicationTaskAtHWM(task, recoveryErr, recovery.authoritativeHWM)
				return
			}
			if recoveryErr == nil && !recovery.resolved {
				pendingDivergenceCause = nil
				backoff = 25 * time.Millisecond
				continue
			}
			if !waitForRecoveryDecision(pendingDivergenceCause, recoveryErr) {
				return
			}
			continue
		}
		if recoveringReplica != "" {
			if task.partitionRef != nil {
				task.partitionRef.MarkReconciliationPending(fmt.Errorf("awaiting conflicting replica %s catch-up", recoveringReplica))
			}
			current, snapshotErr := l.owner.executor.Snapshot(task.topic, task.partition)
			if snapshotErr == nil && !sameReplicationFence(current, task.snapshot) {
				completeReplicationTaskPreservingTail(task, clusterController.ErrPartitionLeaderFenced)
				return
			}
			if snapshotErr != nil || containsReplica(current.RecoveryReplicas, recoveringReplica) || !containsReplica(current.ISR, recoveringReplica) {
				select {
				case <-time.After(25 * time.Millisecond):
					continue
				case <-l.owner.ctx.Done():
					completeReplicationTaskPreservingTail(task, errReplicationQueueClosed)
					return
				}
			}
			recoveringReplica = ""
		}

		snapshot, err := l.replicationSnapshot(task)
		if err == nil && task.duplicate {
			if task.partitionRef == nil {
				err = errors.New("duplicate producer sequence partition is unavailable")
			} else {
				committedHWM := task.partitionRef.GetHWM()
				if committedHWM >= task.commitHWM {
					if evidence, ok := l.owner.executor.(interface {
						reconfirmPartitionLocalCommit(partitionReplicationTask) error
					}); ok {
						currentCommit := task
						currentCommit.snapshot = snapshot
						currentCommit.commitHWM = committedHWM
						if err := evidence.reconfirmPartitionLocalCommit(currentCommit); err != nil {
							completeReplicationTaskAtHWM(task, err, committedHWM)
							return
						}
					}
					completeReplicationTask(task, nil)
					if failures > 0 {
						util.Info("partition replication recovered topic=%s partition=%d ack_mode=%s attempts=%d", task.topic, task.partition, task.ackMode, failures+1)
					}
					return
				}
			}
		}
		if err == nil {
			err = l.owner.executor.ReplicateISR(l.owner.ctx, task, snapshot)
		}
		if err == nil {
			current, snapshotErr := l.owner.executor.Snapshot(task.topic, task.partition)
			if snapshotErr != nil {
				err = snapshotErr
			} else if !sameReplicationFence(current, task.snapshot) {
				err = fmt.Errorf("%w before commit: current=%s/%d/%d requested=%s/%d/%d", clusterController.ErrPartitionLeaderFenced, current.Leader, current.LeaderEpoch, current.LifecycleEpoch, task.snapshot.Leader, task.snapshot.LeaderEpoch, task.snapshot.LifecycleEpoch)
			} else if task.ackMode == ackpolicy.All && !sameReplicationISR(current, snapshot) {
				err = &retryableReplicationStateError{
					message:     fmt.Sprintf("ISR changed during replication: current=%v replicated=%v", current.ISR, snapshot.ISR),
					class:       "insufficient_isr",
					currentISR:  len(current.ISR),
					requiredISR: task.requiredISR,
				}
			}
		}
		commitResult := partitionCommitResult{}
		uncertainCommitPending := false
		uncertainCommitState := topic.PendingPartitionCommit{}
		if err == nil {
			task.snapshot = snapshot
			commitResult, err = l.owner.executor.Commit(task)
			if err != nil && !commitResult.accepted {
				commitResult, uncertainCommitState, uncertainCommitPending, err = l.resolveUncertainCommit(task, err)
				if err != nil && !commitResult.accepted {
					// The command may still apply. Preserve the tail until the
					// materialization scan observes an authoritative boundary.
					util.Error("partition commit outcome unresolved; tail preserved topic=%s partition=%d ack_mode=%s commit_hwm=%d error=%v", task.topic, task.partition, task.ackMode, task.commitHWM, err)
					if !uncertainCommitPending {
						markUncertainPartitionCommit(task, err)
					}
					completeReplicationTaskPreservingTail(task, err)
					return
				}
			}
		}
		if err == nil {
			current, snapshotErr := l.owner.executor.Snapshot(task.topic, task.partition)
			if snapshotErr != nil {
				err = snapshotErr
			} else if !sameReplicationFence(current, task.snapshot) {
				err = fmt.Errorf("%w after commit: current=%s/%d/%d requested=%s/%d/%d", clusterController.ErrPartitionLeaderFenced, current.Leader, current.LeaderEpoch, current.LifecycleEpoch, task.snapshot.Leader, task.snapshot.LeaderEpoch, task.snapshot.LifecycleEpoch)
			}
		}
		if err == nil {
			if uncertainCommitPending {
				completeReplicationTaskAtPendingHWM(task, uncertainCommitState, nil, task.commitHWM)
			} else if acknowledgedRecoveryPending {
				completeReplicationTaskAtHWM(task, nil, task.commitHWM)
			} else {
				completeReplicationTask(task, nil)
			}
			if failures > 0 {
				util.Info("partition replication recovered topic=%s partition=%d ack_mode=%s attempts=%d", task.topic, task.partition, task.ackMode, failures+1)
			}
			return
		}
		if commitResult.accepted {
			if uncertainCommitPending {
				completeReplicationTaskAtPendingHWM(task, uncertainCommitState, err, commitResult.hwm)
			} else {
				completeReplicationTaskAtHWM(task, err, commitResult.hwm)
			}
			return
		}
		if l.owner.ctx.Err() != nil {
			if acknowledgedRecoveryPending {
				completeReplicationTaskPreservingTail(task, errReplicationQueueClosed)
			} else {
				completeReplicationTask(task, errReplicationQueueClosed)
			}
			return
		}
		if replicaDivergenceError(err) {
			recovery, recoveryErr := l.owner.executor.RecoverReplicaDivergence(task, err)
			if recovery.waitForReplica != "" {
				recoveringReplica = recovery.waitForReplica
				acknowledgedRecoveryPending = true
				continue
			}
			if task.ackMode == ackpolicy.Leader && !recovery.hasAuthoritativeHWM && (recovery.resolved || recoveryErr != nil) {
				pendingDivergenceCause = err
				if !waitForRecoveryDecision(err, recoveryErr) {
					return
				}
				continue
			}
			if recovery.resolved {
				if recovery.hasAuthoritativeHWM {
					completeReplicationTaskAtHWM(task, recoveryErr, recovery.authoritativeHWM)
				} else {
					completeReplicationTask(task, recoveryErr)
				}
				return
			}
			if recoveryErr != nil {
				completeReplicationTask(task, recoveryErr)
				return
			}
			failures++
			metrics.ReplicationRetries.WithLabelValues(task.topic, string(task.ackMode), "replica_offset_gap").Inc()
			util.Error("partition replica quarantined after offset divergence topic=%s partition=%d broker=%s ack_mode=%s error=%v", task.topic, task.partition, replicaErrorBrokerID(err), task.ackMode, err)
			backoff = 25 * time.Millisecond
			continue
		}

		class := replicationErrorClass(err)
		if isReplicationFenceError(err) {
			util.Error("partition replication fenced topic=%s partition=%d ack_mode=%s error_class=%s error=%v", task.topic, task.partition, task.ackMode, class, err)
			if acknowledgedRecoveryPending {
				completeReplicationTaskPreservingTail(task, err)
			} else {
				completeReplicationTask(task, err)
			}
			return
		}
		var isrStateErr *retryableReplicationStateError
		if task.ackMode == ackpolicy.All && errors.As(err, &isrStateErr) && isrStateErr.belowMinimumISR() {
			util.Error("partition replication rejected below minISR topic=%s partition=%d current_isr=%d required_isr=%d", task.topic, task.partition, isrStateErr.currentISR, isrStateErr.requiredISR)
			completeReplicationTask(task, err)
			return
		}
		retryTransactionStateLag := false
		transactionStateLag := replicaTransactionStateLag(task, err)
		if transactionStateLag {
			if transactionStateLagSince.IsZero() {
				transactionStateLagSince = time.Now()
			}
			retryTransactionStateLag = time.Since(transactionStateLagSince) < DefaultFSMApplyTimeout
			if retryTransactionStateLag {
				class = "transaction_state_lag"
			}
		}
		if !retryTransactionStateLag && (transactionStateLag || !isRetryableReplicationError(err)) {
			util.Error("partition replication failed permanently topic=%s partition=%d ack_mode=%s error_class=%s error=%v", task.topic, task.partition, task.ackMode, class, err)
			if acknowledgedRecoveryPending {
				completeReplicationTaskPreservingTail(task, err)
			} else {
				completeReplicationTask(task, err)
			}
			return
		}
		failures++
		metrics.ReplicationRetries.WithLabelValues(task.topic, string(task.ackMode), class).Inc()
		if task.ackMode != ackpolicy.All {
			metrics.AsyncReplicationFailures.WithLabelValues(task.topic, class).Inc()
		}
		if failures == 1 || failures&(failures-1) == 0 {
			util.Error("partition replication retrying topic=%s partition=%d ack_mode=%s attempt=%d error_class=%s error=%v", task.topic, task.partition, task.ackMode, failures, class, err)
		}
		select {
		case <-time.After(backoff):
			backoff = min(backoff*2, time.Second)
		case <-l.owner.ctx.Done():
			if acknowledgedRecoveryPending {
				completeReplicationTaskPreservingTail(task, errReplicationQueueClosed)
			} else {
				completeReplicationTask(task, errReplicationQueueClosed)
			}
			return
		}
	}
}

// A committed TXN_SYNC may reach the partition leader before another ISR
// replica has applied it. Only that replica's staged-record response is a
// transient replication error, and the lane retries it for a bounded window.
func replicaTransactionStateLag(task partitionReplicationTask, err error) bool {
	var replicaErr interface {
		ReplicationErrorCode() string
		ReplicaBrokerID() string
	}
	if !errors.As(err, &replicaErr) || replicaErr.ReplicationErrorCode() != "transaction_record_not_staged" || replicaErr.ReplicaBrokerID() == "" || len(task.command.Messages) == 0 {
		return false
	}
	transactionalID := task.command.Messages[0].TransactionalID
	if transactionalID == "" {
		return false
	}
	for _, message := range task.command.Messages[1:] {
		if message.TransactionalID != transactionalID {
			return false
		}
	}
	return true
}

func replicaDivergenceError(err error) bool {
	var classified interface{ ReplicationErrorCode() string }
	if !errors.As(err, &classified) {
		return false
	}
	switch classified.ReplicationErrorCode() {
	case "replica_offset_gap", "replica_offset_conflict":
		return true
	default:
		return false
	}
}

func replicaErrorBrokerID(err error) string {
	var classified interface{ ReplicaBrokerID() string }
	if errors.As(err, &classified) {
		return classified.ReplicaBrokerID()
	}
	return "unknown"
}

func (l *partitionReplicationLane) replicationSnapshot(task partitionReplicationTask) (clusterController.PartitionReplicationSnapshot, error) {
	current, err := l.owner.executor.Snapshot(task.topic, task.partition)
	if err != nil {
		return clusterController.PartitionReplicationSnapshot{}, err
	}
	if !sameReplicationFence(current, task.snapshot) {
		return clusterController.PartitionReplicationSnapshot{}, fmt.Errorf("%w: current=%s/%d/%d requested=%s/%d/%d", clusterController.ErrPartitionLeaderFenced, current.Leader, current.LeaderEpoch, current.LifecycleEpoch, task.snapshot.Leader, task.snapshot.LeaderEpoch, task.snapshot.LifecycleEpoch)
	}
	if task.ackMode == ackpolicy.All {
		if len(current.ISR) < task.requiredISR {
			return clusterController.PartitionReplicationSnapshot{}, &retryableReplicationStateError{
				message:     fmt.Sprintf("insufficient in-sync replicas: got %d, want minISR %d", len(current.ISR), task.requiredISR),
				class:       "insufficient_isr",
				currentISR:  len(current.ISR),
				requiredISR: task.requiredISR,
			}
		}
		return current, nil
	}
	return current, nil
}

// Retry only the same metadata commit while retaining append ownership. Retrying
// the whole replication lane could reuse or reconcile an uncertain tail. An
// accepted result is handled by the existing authoritative-HWM completion path.
func (l *partitionReplicationLane) resolveUncertainCommit(task partitionReplicationTask, cause error) (partitionCommitResult, topic.PendingPartitionCommit, bool, error) {
	timeout := l.owner.uncertainCommitTimeout
	if timeout <= 0 {
		timeout = DefaultFSMApplyTimeout
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	pending := false
	pendingState := topic.PendingPartitionCommit{}
	for {
		if isReplicationFenceError(cause) {
			return partitionCommitResult{}, pendingState, pending, cause
		}
		select {
		case <-l.owner.ctx.Done():
			return partitionCommitResult{}, pendingState, pending, errors.Join(errReplicationQueueClosed, cause)
		case <-deadline.C:
			pendingState = markUncertainPartitionCommit(task, cause)
			pending = true
			tick.Reset(time.Second)
			continue
		case <-tick.C:
		}
		current, err := l.owner.executor.Snapshot(task.topic, task.partition)
		if err != nil {
			cause = err
			continue
		}
		if !sameReplicationFence(current, task.snapshot) {
			return partitionCommitResult{}, pendingState, pending, fmt.Errorf("%w while resolving uncertain commit", clusterController.ErrPartitionLeaderFenced)
		}
		result, err := l.owner.executor.Commit(task)
		if err == nil || result.accepted {
			return result, pendingState, pending, err
		}
		cause = err
	}
}

func markUncertainPartitionCommit(task partitionReplicationTask, cause error) topic.PendingPartitionCommit {
	if task.partitionRef == nil {
		return topic.PendingPartitionCommit{}
	}
	return task.partitionRef.MarkUncertainPartitionCommit(topic.UncertainPartitionCommit{
		Cause:          cause,
		Leader:         task.snapshot.Leader,
		LeaderEpoch:    task.snapshot.LeaderEpoch,
		LifecycleEpoch: task.snapshot.LifecycleEpoch,
		PartitionCount: task.snapshot.PartitionCount,
		TargetHWM:      task.commitHWM,
	})
}

func sameReplicationFence(left, right clusterController.PartitionReplicationSnapshot) bool {
	return left.Leader == right.Leader &&
		left.LeaderEpoch == right.LeaderEpoch &&
		left.PartitionCount == right.PartitionCount &&
		left.LifecycleEpoch == right.LifecycleEpoch
}

func sameReplicationISR(left, right clusterController.PartitionReplicationSnapshot) bool {
	return left.ISRRevision == right.ISRRevision && sameBrokerSet(left.ISR, right.ISR)
}

func sameBrokerSet(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	members := make(map[string]struct{}, len(left))
	for _, brokerID := range left {
		members[brokerID] = struct{}{}
	}
	for _, brokerID := range right {
		if _, found := members[brokerID]; !found {
			return false
		}
		delete(members, brokerID)
	}
	return true
}

func completeReplicationTask(task partitionReplicationTask, err error) {
	completeReplicationTaskWithHWM(task, err, 0, false, nil)
}

func completeReplicationTaskAtHWM(task partitionReplicationTask, err error, authoritativeHWM uint64) {
	completeReplicationTaskWithHWM(task, err, authoritativeHWM, true, nil)
}

func completeReplicationTaskAtPendingHWM(task partitionReplicationTask, pending topic.PendingPartitionCommit, err error, authoritativeHWM uint64) {
	completeReplicationTaskWithHWM(task, err, authoritativeHWM, true, &pending)
}

// completeReplicationTaskPreservingTail releases ownership without rolling an
// already acknowledged append back to the previous local HWM. The recovery
// marker remains set so readiness and future leader writes stay fail-closed
// until verified recovery reconciles an authoritative committed HWM.
func completeReplicationTaskPreservingTail(task partitionReplicationTask, err error) {
	if task.releaseMutation != nil {
		task.releaseMutation()
	}
	if task.releaseWrite != nil {
		task.releaseWrite()
	}
	if task.result == nil {
		return
	}
	select {
	case task.result <- err:
	default:
	}
}

func completeReplicationTaskWithHWM(task partitionReplicationTask, err error, authoritativeHWM uint64, hasAuthoritativeHWM bool, pending *topic.PendingPartitionCommit) {
	if task.releaseMutation != nil {
		task.releaseMutation()
	}
	if (err != nil || hasAuthoritativeHWM) && task.partitionRef != nil {
		committedHWM := task.partitionRef.GetHWM()
		if hasAuthoritativeHWM {
			committedHWM = authoritativeHWM
		}
		var reconcileErr error
		if pending != nil {
			reconcileErr = task.partitionRef.ReconcilePendingPartitionCommit(*pending, committedHWM)
		} else {
			reconcileErr = task.partitionRef.ReconcileCommittedHWM(committedHWM)
		}
		if reconcileErr != nil {
			if pending == nil {
				task.partitionRef.MarkReconciliationPending(reconcileErr)
			}
			err = errors.Join(err, fmt.Errorf("reconcile failed replication to committed HWM %d: %w", committedHWM, reconcileErr))
		} else {
			task.partitionRef.FlushDisk()
		}
	}
	if task.releaseWrite != nil {
		task.releaseWrite()
	}
	if task.result == nil {
		return
	}
	select {
	case task.result <- err:
	default:
	}
}

func isReplicationFenceError(err error) bool {
	return errors.Is(err, clusterController.ErrPartitionLeaderFenced) ||
		errors.Is(err, clusterController.ErrPartitionMetadataNotFound)
}

type classifiedReplicationError interface {
	Retryable() bool
	ReplicationErrorClass() string
}

func isRetryableReplicationError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var classified classifiedReplicationError
	if errors.As(err, &classified) {
		return classified.Retryable()
	}
	var networkErr net.Error
	return errors.As(err, &networkErr)
}

func replicationErrorClass(err error) string {
	if err == nil {
		return "none"
	}
	var classified classifiedReplicationError
	if errors.As(err, &classified) {
		return classified.ReplicationErrorClass()
	}
	value := strings.ToLower(err.Error())
	switch {
	case isReplicationFenceError(err):
		return "fenced"
	case strings.Contains(value, "in-sync") || strings.Contains(value, "isr"):
		return "insufficient_isr"
	case strings.Contains(value, "timeout") || strings.Contains(value, "deadline"):
		return "timeout"
	case strings.Contains(value, "cancel"):
		return "cancelled"
	case errors.Is(err, errReplicationQueueClosed):
		return "shutdown"
	default:
		return "replication"
	}
}
