package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/util"
)

const defaultHeartbeatTimeout = 3 * time.Second

type CommandApplier interface {
	ApplyCommand(prefix string, data []byte) error
	IsLeader() bool
}

type ISRManager struct {
	fsm              *fsm.BrokerFSM
	brokerID         string
	applier          CommandApplier
	mu               sync.RWMutex
	lastSeen         map[string]time.Time
	heartbeatTimeout time.Duration
	leaderSince      time.Time

	proofMu                    sync.Mutex
	emptyProofs                map[string]map[string]receivedEmptyISRProof
	consumerReadmissions       map[string]map[string]receivedEmptyISRProof
	consumerPartitionWitnesses map[string]map[string]receivedEmptyISRProof
	emptyPending               map[string]fsm.ISREmptyRecoveryCommand
	emptyRecoveryActive        map[string]bool
	localProofs                []fsm.ISRCatchupProof
	localProofsAt              time.Time
	ordinaryProofs             []fsm.ISRCatchupProof
	ordinaryProofsAt           time.Time
	emptyObserved              map[string]time.Time

	ctx       context.Context
	cancel    context.CancelFunc
	startOnce sync.Once
	done      chan struct{}
}

type receivedEmptyISRProof struct {
	proof         fsm.ISRCatchupProof
	receivedAt    time.Time
	contradiction *fsm.ISRCatchupProof
}

// NewISRManager creates a new ISRManager. The provided ctx controls the lifetime
// of the background ISR-check goroutine started by Start().
func NewISRManager(ctx context.Context, brokerFSM *fsm.BrokerFSM, brokerID string, heartbeatTimeout time.Duration, applier CommandApplier, configuredMinISR ...int) *ISRManager {
	if heartbeatTimeout <= 0 {
		heartbeatTimeout = defaultHeartbeatTimeout
	}

	lastSeen := make(map[string]time.Time)
	if brokerID != "" {
		lastSeen[brokerID] = time.Now()
	}

	childCtx, cancel := context.WithCancel(ctx)
	defaultMinISR := 1
	if len(configuredMinISR) > 0 && configuredMinISR[0] > 0 {
		defaultMinISR = configuredMinISR[0]
	}
	if brokerFSM != nil {
		brokerFSM.SetDefaultMinISR(defaultMinISR)
	}

	return &ISRManager{
		fsm:                        brokerFSM,
		brokerID:                   brokerID,
		applier:                    applier,
		lastSeen:                   lastSeen,
		heartbeatTimeout:           heartbeatTimeout,
		emptyProofs:                make(map[string]map[string]receivedEmptyISRProof),
		consumerReadmissions:       make(map[string]map[string]receivedEmptyISRProof),
		consumerPartitionWitnesses: make(map[string]map[string]receivedEmptyISRProof),
		emptyPending:               make(map[string]fsm.ISREmptyRecoveryCommand),
		emptyRecoveryActive:        make(map[string]bool),
		emptyObserved:              make(map[string]time.Time),
		ctx:                        childCtx,
		cancel:                     cancel,
		done:                       make(chan struct{}),
	}
}

func (i *ISRManager) Start() {
	i.startOnce.Do(func() {
		proofDone := make(chan struct{})
		ordinaryDone := make(chan struct{})
		recoveryDone := make(chan struct{})
		go func() {
			defer close(proofDone)
			i.runProofWorker()
		}()
		go func() {
			defer close(ordinaryDone)
			i.runOrdinaryProofWorker()
		}()
		go func() {
			defer close(recoveryDone)
			i.runEmptyISRRecoveryWorker()
		}()
		go func() {
			defer close(i.done)
			defer func() { <-proofDone; <-ordinaryDone; <-recoveryDone }()
			// Check ISR and Heartbeats more frequently
			ticker := time.NewTicker(1 * time.Second)
			defer ticker.Stop()

			for {
				if i.ctx.Err() != nil {
					return
				}
				select {
				case <-ticker.C:
					i.UpdateHeartbeat(i.brokerID)
					i.refreshAllISRs()
					i.CleanStaleHeartbeats()
				case <-i.ctx.Done():
					return
				}
			}
		}()
	})
}

// A single, cancellable worker performs expensive proofs independently of
// heartbeat traffic and normal ISR refresh. Cached disk checkpoints are
// revalidated by the FSM before each new publication.
func (i *ISRManager) runProofWorker() {
	delay := time.Second
	for i.ctx.Err() == nil {
		if i.fsm != nil {
			// Never retransmit a proof while its next potentially slow
			// evidence validation is in progress.
			i.proofMu.Lock()
			i.localProofs = nil
			i.proofMu.Unlock()
			empty, err := i.fsm.BuildEmptyISRRecoveryProofsContext(i.ctx, i.brokerID)
			readmission, readmissionErr := i.fsm.BuildConsumerCertifiedReadmissionProofsContext(i.ctx, i.brokerID)
			empty = append(empty, readmission...)
			if err == nil {
				err = readmissionErr
			}
			i.proofMu.Lock()
			i.localProofs = empty
			i.localProofsAt = time.Now()
			i.proofMu.Unlock()
			if err != nil {
				recordISRProof(ISRProofOutcomeRejected, ISRProofReasonBuild)
				util.Debug("empty ISR proof generation deferred: reason=%s", fsm.EmptyISRProofErrorReason(err))
				if len(empty) == 0 {
					delay = min(8*time.Second, 2*delay)
				} else {
					delay = time.Second
				}
			} else {
				delay = time.Second
			}
		}
		// #nosec G404 -- Retry jitter is not security-sensitive randomness.
		timer := time.NewTimer(delay + time.Duration(rand.Int64N(int64(delay/4))))
		select {
		case <-i.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// Certified consumer recovery can wait on Raft independently of an incoming
// liveness heartbeat and of the local disk proof worker.
func (i *ISRManager) runEmptyISRRecoveryWorker() {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-i.ctx.Done():
			return
		case <-ticker.C:
			_ = i.retryPendingEmptyISRRecoveries()
		}
	}
}

func (i *ISRManager) runOrdinaryProofWorker() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if i.fsm != nil {
			ctx, cancel := context.WithTimeout(i.ctx, 100*time.Millisecond)
			proofs := i.fsm.BuildOrdinaryISRCatchupProofsContext(ctx, i.brokerID)
			cancel()
			i.proofMu.Lock()
			i.ordinaryProofs, i.ordinaryProofsAt = proofs, time.Now()
			i.proofMu.Unlock()
		}
		select {
		case <-i.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Stop cancels and joins the ISR owner, including when it has not started yet.
func (i *ISRManager) Stop() {
	if i.cancel != nil {
		i.cancel()
	}
	i.startOnce.Do(func() { close(i.done) })
	<-i.done
}

func (i *ISRManager) refreshAllISRs() {
	if i.applier != nil && !i.applier.IsLeader() {
		return
	}

	partitionKeys := i.fsm.GetAllPartitionKeys()
	i.proofMu.Lock()
	for key := range i.emptyObserved {
		if i.fsm.GetPartitionMetadata(key) == nil {
			delete(i.emptyObserved, key)
			if separator := strings.LastIndex(key, "-"); separator > 0 {
				topic, partition := key[:separator], key[separator+1:]
				metrics.EmptyISRAge.DeleteLabelValues(topic, partition)
				metrics.EmptyISRRequired.DeleteLabelValues(topic, partition)
				metrics.EmptyISRMatch.DeleteLabelValues(topic, partition)
				metrics.EmptyISRLocalLag.DeleteLabelValues(topic, partition)
			}
		}
	}
	i.proofMu.Unlock()
	for _, key := range partitionKeys {
		idx := strings.LastIndex(key, "-")
		if idx == -1 {
			continue
		}
		topic := key[:idx]
		partition, err := strconv.Atoi(key[idx+1:])
		if err != nil {
			util.Warn("ISRManager: skipping invalid partition key: %s", key)
			continue
		}

		i.ComputeISR(topic, partition)
	}
}

func (i *ISRManager) UpdateHeartbeat(brokerID string) {
	if brokerID == "" {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.lastSeen[brokerID] = time.Now()
}

// IsBrokerAlive reports heartbeat liveness with a leadership grace period so
// a newly elected leader does not immediately deactivate peers before it has
// had a chance to observe their heartbeats.
func (i *ISRManager) IsBrokerAlive(brokerID string) bool {
	if brokerID == "" {
		return false
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.isBrokerAliveLocked(brokerID, time.Now())
}

func (i *ISRManager) isBrokerAliveLocked(brokerID string, now time.Time) bool {
	if brokerID == i.brokerID {
		return true
	}
	if !i.leaderSince.IsZero() && now.Sub(i.leaderSince) <= i.heartbeatTimeout {
		return true
	}
	lastSeen, ok := i.lastSeen[brokerID]
	return ok && now.Sub(lastSeen) <= i.heartbeatTimeout
}

func (i *ISRManager) BuildCatchupProofs() []fsm.ISRCatchupProof {
	i.proofMu.Lock()
	age := time.Since(i.localProofsAt)
	// Retry the same certified inputs on subsequent heartbeats until the
	// worker replaces or expires them. A contended publication check must
	// not consume the only opportunity to send an otherwise current witness.
	var proofs []fsm.ISRCatchupProof
	retained := i.localProofs[:0]
	for _, proof := range i.localProofs {
		if proof.ConsumerHistory != nil {
			if age > i.heartbeatTimeout {
				metrics.EmptyISRProofAttempts.WithLabelValues("publication_expired").Inc()
				continue
			}
			retained = append(retained, proof)
			proofs = append(proofs, proof)
		} else if age <= time.Second {
			proofs = append(proofs, proof)
		}
	}
	clear(i.localProofs[len(retained):])
	i.localProofs = retained
	if time.Since(i.ordinaryProofsAt) <= time.Second {
		proofs = append(proofs, i.ordinaryProofs...)
	}
	i.ordinaryProofs = nil
	i.proofMu.Unlock()
	valid := proofs[:0]
	for _, proof := range proofs {
		if proof.ConsumerHistory == nil || i.fsm != nil && i.fsm.ConsumerEmptyISRProofStillLocalFast(proof) {
			valid = append(valid, proof)
		}
	}
	return valid
}

func (i *ISRManager) SubmitCatchupProofs(nodeID string, proofs []fsm.ISRCatchupProof) error {
	for _, proof := range proofs {
		if proof.BrokerID != nodeID {
			recordISRProof(ISRProofOutcomeRejected, ISRProofReasonIdentityMismatch)
			return fmt.Errorf("ISR catch-up proof broker %q does not match authenticated heartbeat node %q", proof.BrokerID, nodeID)
		}
	}
	if i.applier == nil || !i.applier.IsLeader() {
		return nil
	}
	if i.fsm == nil {
		recordISRProof(ISRProofOutcomeRejected, ISRProofReasonFSMUnavailable)
		return fmt.Errorf("FSM is unavailable for ISR catch-up validation")
	}
	if len(proofs) == 0 {
		i.clearCompletedEmptyISRRecoveries()
		return nil
	}
	var firstErr error
	requiredProofs := make([]fsm.ISRCatchupProof, 0, len(proofs))
	emptyKeys := make(map[string]struct{})
	for _, proof := range proofs {
		if proof.ConsumerHistory != nil && proof.ConsumerHistory.PartitionOnly {
			if i.fsm.ValidateConsumerPartitionWitness(proof) == nil {
				i.proofMu.Lock()
				i.storeCertifiedProofLocked(i.consumerPartitionWitnesses, emptyISRPartitionKey(proof), proof)
				i.proofMu.Unlock()
			}
			continue
		}
		if proof.ConsumerReadmission {
			if err := i.fsm.ValidateConsumerCertifiedReadmissionWitness(proof); err != nil {
				recordISRProof(ISRProofOutcomeRejected, ISRProofReasonValidation)
				continue
			}
			i.proofMu.Lock()
			i.storeCertifiedProofLocked(i.consumerReadmissions, emptyISRPartitionKey(proof), proof)
			i.proofMu.Unlock()
			continue
		}
		if isEmptyISRRecoveryProof(proof) {
			if err := i.fsm.ValidateEmptyISRRecoveryProof(proof); err != nil {
				if errors.Is(err, fsm.ErrPartitionCommitFenced) {
					continue
				}
				recordISRProof(ISRProofOutcomeRejected, ISRProofReasonValidation)
				if proof.ConsumerHistory == nil && firstErr == nil {
					firstErr = err
				}
				continue
			}
			key := emptyISRPartitionKey(proof)
			i.proofMu.Lock()
			i.storeCertifiedProofLocked(i.emptyProofs, key, proof)
			i.proofMu.Unlock()
			if proof.ConsumerHistory == nil {
				emptyKeys[key] = struct{}{}
			}
			continue
		}
		required, err := i.fsm.ValidateISRCatchupProof(proof)
		if errors.Is(err, fsm.ErrConsumerCertifiedReadmissionRequired) {
			continue
		}
		if err != nil {
			recordISRProof(ISRProofOutcomeRejected, ISRProofReasonValidation)
			return err
		}
		if required {
			requiredProofs = append(requiredProofs, proof)
		} else {
			recordISRProof(ISRProofOutcomeAccepted, ISRProofReasonAlreadyInISR)
		}
	}
	for key := range emptyKeys {
		if err := i.tryEmptyISRRecovery(key); err != nil {
			return err
		}
	}
	for _, proof := range requiredProofs {
		data, err := json.Marshal(proof)
		if err != nil {
			recordISRProof(ISRProofOutcomeRejected, ISRProofReasonEncoding)
			return fmt.Errorf("marshal ISR catch-up proof: %w", err)
		}
		if err := i.applier.ApplyCommand("ISR_CATCHUP", data); err != nil {
			recordISRProof(ISRProofOutcomeRejected, ISRProofReasonApply)
			return fmt.Errorf("apply ISR catch-up proof for %s-%d: %w", proof.Topic, proof.Partition, err)
		}
		recordISRProof(ISRProofOutcomeAccepted, ISRProofReasonApplied)
	}
	return firstErr
}

func (i *ISRManager) storeCertifiedProofLocked(inventory map[string]map[string]receivedEmptyISRProof, key string, proof fsm.ISRCatchupProof) {
	if inventory[key] == nil {
		inventory[key] = make(map[string]receivedEmptyISRProof)
	}
	received := receivedEmptyISRProof{proof: proof, receivedAt: time.Now()}
	previous := inventory[key][proof.BrokerID]
	if proof.ConsumerHistory != nil && previous.proof.ConsumerHistory != nil &&
		proof.ConsumerHistory.AuthorityDigest == previous.proof.ConsumerHistory.AuthorityDigest && proof.IncarnationID == previous.proof.IncarnationID && proof.IncarnationEpoch == previous.proof.IncarnationEpoch {
		received.contradiction = previous.contradiction
		if received.contradiction != nil && sameConsumerEmptyISRReceivedProof(proof, *received.contradiction) {
			old := previous.proof
			received.contradiction = &old
		}
		if received.contradiction == nil && !sameConsumerEmptyISRReceivedProof(proof, previous.proof) {
			old := previous.proof
			received.contradiction = &old
			metrics.EmptyISRProofAttempts.WithLabelValues("contradictory_broker_witness").Inc()
		}
	}
	inventory[key][proof.BrokerID] = received
}

func sameConsumerEmptyISRReceivedProof(a, b fsm.ISRCatchupProof) bool {
	return a.ConsumerHistory != nil && b.ConsumerHistory != nil &&
		a.ConsumerHistory.AuthorityDigest == b.ConsumerHistory.AuthorityDigest && a.ConsumerHistory.HistoryVectorDigest == b.ConsumerHistory.HistoryVectorDigest &&
		a.ConsumerHistory.ReplayDigest == b.ConsumerHistory.ReplayDigest &&
		a.RetainedPrefix != nil && b.RetainedPrefix != nil && a.RetainedPrefix.HistoryDigest == b.RetainedPrefix.HistoryDigest
}

func (i *ISRManager) clearCompletedEmptyISRRecoveries() {
	i.proofMu.Lock()
	defer i.proofMu.Unlock()
	for key, command := range i.emptyPending {
		meta := i.fsm.GetPartitionMetadata(key)
		if meta == nil || len(meta.ISR) != 0 {
			if meta != nil {
				metrics.EmptyISRProgress.WithLabelValues(command.Topic, strconv.Itoa(command.Partition)).SetToCurrentTime()
			}
			delete(i.emptyPending, key)
			delete(i.emptyProofs, key)
		}
	}
}

func isEmptyISRRecoveryProof(proof fsm.ISRCatchupProof) bool {
	return proof.LineagePrefix != nil || proof.RetainedPrefix != nil || proof.ConsumerHistory != nil
}

func emptyISRPartitionKey(proof fsm.ISRCatchupProof) string {
	return proof.Topic + "-" + strconv.Itoa(proof.Partition)
}

func (i *ISRManager) retryPendingEmptyISRRecoveries() error {
	if i.fsm != nil && i.fsm.ConsumerDistributedRecoveryNeeded() && i.applier != nil && i.applier.IsLeader() {
		if err := i.tryConsumerDistributedRecovery(); err != nil {
			return err
		}
	}
	i.proofMu.Lock()
	keySet := make(map[string]bool, len(i.emptyPending))
	for key := range i.emptyPending {
		keySet[key] = true
	}
	for key, received := range i.emptyProofs {
		expired := false
		for id, witness := range received {
			if time.Since(witness.receivedAt) > i.heartbeatTimeout {
				delete(received, id)
				expired = true
			} else if witness.proof.ConsumerHistory != nil {
				keySet[key] = true
			}
		}
		if len(received) == 0 {
			delete(i.emptyProofs, key)
		}
		if expired {
			if separator := strings.LastIndex(key, "-"); separator > 0 {
				metrics.EmptyISRMatch.DeleteLabelValues(key[:separator], key[separator+1:])
			}
		}
	}
	readmissionKeys := make([]string, 0, len(i.consumerReadmissions))
	for key, received := range i.consumerReadmissions {
		for id, witness := range received {
			if time.Since(witness.receivedAt) > i.heartbeatTimeout {
				delete(received, id)
			}
		}
		if len(received) == 0 {
			delete(i.consumerReadmissions, key)
		} else {
			readmissionKeys = append(readmissionKeys, key)
		}
	}
	i.proofMu.Unlock()
	keys := make([]string, 0, len(keySet))
	for key := range keySet {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var firstErr error
	for _, key := range keys {
		if err := i.tryEmptyISRRecovery(key); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	sort.Strings(readmissionKeys)
	for _, key := range readmissionKeys {
		if err := i.tryConsumerCertifiedReadmission(key); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Cancellation stops waiting on an admitted Raft command; the replicated
// fences remain authoritative if it later commits.
func (i *ISRManager) applyRecoveryCommand(prefix string, data []byte) error {
	if applier, ok := i.applier.(interface {
		ApplyCommandContext(context.Context, string, []byte) error
	}); ok {
		return applier.ApplyCommandContext(i.ctx, prefix, data)
	}
	return i.applier.ApplyCommand(prefix, data)
}

func (i *ISRManager) tryConsumerCertifiedReadmission(key string) error {
	if i.fsm != nil && i.fsm.ConsumerDistributedRecovery() {
		return nil
	}
	if i.applier == nil || !i.applier.IsLeader() {
		return nil
	}
	i.proofMu.Lock()
	var proofs []fsm.ISRCatchupProof
	for _, received := range i.consumerReadmissions[key] {
		if time.Since(received.receivedAt) <= i.heartbeatTimeout {
			proofs = append(proofs, received.proof)
			if received.contradiction != nil {
				proofs = append(proofs, *received.contradiction)
			}
		}
	}
	i.proofMu.Unlock()
	command, ready, err := i.fsm.BuildConsumerCertifiedReadmission(proofs)
	if err != nil {
		return i.recordConsumerCertifiedConflict(key, err)
	}
	if !ready {
		return nil
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if err := i.applyRecoveryCommand("ISR_CONSUMER_READMIT", data); err != nil {
		return err
	}
	i.proofMu.Lock()
	delete(i.consumerReadmissions, key)
	i.proofMu.Unlock()
	metrics.EmptyISRProgress.WithLabelValues(command.Receiver.Topic, strconv.Itoa(command.Receiver.Partition)).SetToCurrentTime()
	return nil
}

func (i *ISRManager) recordConsumerCertifiedConflict(key string, err error) error {
	var conflict *fsm.ConsumerEmptyISRConflictError
	if !errors.As(err, &conflict) {
		return err
	}
	data, marshalErr := json.Marshal(conflict)
	if marshalErr != nil {
		return marshalErr
	}
	if applyErr := i.applyRecoveryCommand("CONSUMER_EMPTY_ISR_CONFLICT", data); applyErr != nil {
		return applyErr
	}
	metrics.EmptyISRProofAttempts.WithLabelValues("conflict_quarantine").Inc()
	util.Warn("consumer empty ISR recovery held: contradictory certified witnesses for %s", key)
	return nil
}

func (i *ISRManager) tryEmptyISRRecovery(key string) error {
	if strings.HasPrefix(key, config.ConsumerOffsetsTopicName+"-") && i.fsm != nil && i.fsm.ConsumerDistributedRecovery() {
		return nil
	}
	if i.applier == nil || !i.applier.IsLeader() {
		return nil
	}
	i.proofMu.Lock()
	if i.emptyRecoveryActive[key] {
		i.proofMu.Unlock()
		return nil
	}
	command, pending := i.emptyPending[key]
	if pending {
		meta := i.fsm.GetPartitionMetadata(key)
		if meta == nil || len(meta.ISR) != 0 {
			if meta != nil {
				metrics.EmptyISRProgress.WithLabelValues(command.Topic, strconv.Itoa(command.Partition)).SetToCurrentTime()
			}
			delete(i.emptyPending, key)
			delete(i.emptyProofs, key)
			i.proofMu.Unlock()
			return nil
		}
		if len(command.Proofs) > 0 && command.Proofs[0].ConsumerHistory != nil {
			// Re-evaluate every current witness. An unselected member may
			// have supplied contradictory evidence after the first attempt.
			delete(i.emptyPending, key)
			pending = false
		} else {
			for _, proof := range command.Proofs {
				received, exists := i.emptyProofs[key][proof.BrokerID]
				if !exists || time.Since(received.receivedAt) > i.heartbeatTimeout ||
					i.fsm.ValidateEmptyISRRecoveryProof(proof) != nil {
					delete(i.emptyPending, key)
					delete(i.emptyProofs, key)
					i.proofMu.Unlock()
					return nil
				}
			}
		}
	}
	var proofs []fsm.ISRCatchupProof
	if !pending {
		now := time.Now()
		for brokerID, received := range i.emptyProofs[key] {
			if now.Sub(received.receivedAt) > i.heartbeatTimeout {
				delete(i.emptyProofs[key], brokerID)
				continue
			}
			proofs = append(proofs, received.proof)
			if received.contradiction != nil {
				proofs = append(proofs, *received.contradiction)
			}
		}
	}
	i.emptyRecoveryActive[key] = true
	i.proofMu.Unlock()

	if !pending {
		var ready bool
		var err error
		command, ready, err = i.fsm.BuildISREmptyRecoveryCommand(proofs)
		if err != nil || !ready {
			fenced := errors.Is(err, fsm.ErrPartitionCommitFenced)
			i.proofMu.Lock()
			delete(i.emptyRecoveryActive, key)
			if fenced {
				delete(i.emptyProofs, key)
			}
			i.proofMu.Unlock()
			if fenced {
				return nil
			}
			return i.recordConsumerCertifiedConflict(key, err)
		}
		i.proofMu.Lock()
		i.emptyPending[key] = command
		i.proofMu.Unlock()
	}
	data, err := json.Marshal(command)
	if err == nil {
		err = i.applyRecoveryCommand("ISR_EMPTY_RECOVER", data)
	}
	i.proofMu.Lock()
	delete(i.emptyRecoveryActive, key)
	fenced := errors.Is(err, fsm.ErrPartitionCommitFenced)
	if err == nil || fenced {
		delete(i.emptyPending, key)
		delete(i.emptyProofs, key)
	}
	i.proofMu.Unlock()
	if err != nil && !fenced {
		return fmt.Errorf("apply empty ISR recovery for %s: %w", key, err)
	}
	if err == nil {
		recordISRProof(ISRProofOutcomeAccepted, ISRProofReasonApplied)
		metrics.EmptyISRProgress.WithLabelValues(command.Topic, strconv.Itoa(command.Partition)).SetToCurrentTime()
	}
	return nil
}

func (i *ISRManager) SetLeader(isLeader bool) {
	i.mu.Lock()
	if isLeader {
		if i.leaderSince.IsZero() {
			i.leaderSince = time.Now()
			// Mark self as alive immediately
			i.lastSeen[i.brokerID] = time.Now()
			util.Info("ISRManager: Successfully became leader at %v", i.leaderSince)
		}
	} else {
		i.leaderSince = time.Time{}
	}
	i.mu.Unlock()
	i.proofMu.Lock()
	if !isLeader {
		for key := range i.emptyObserved {
			if separator := strings.LastIndex(key, "-"); separator > 0 {
				topic, partition := key[:separator], key[separator+1:]
				metrics.EmptyISRAge.DeleteLabelValues(topic, partition)
				metrics.EmptyISRRequired.DeleteLabelValues(topic, partition)
				metrics.EmptyISRMatch.DeleteLabelValues(topic, partition)
			}
		}
		clear(i.emptyObserved)
	}
	i.emptyProofs = make(map[string]map[string]receivedEmptyISRProof)
	i.consumerReadmissions = make(map[string]map[string]receivedEmptyISRProof)
	i.consumerPartitionWitnesses = make(map[string]map[string]receivedEmptyISRProof)
	i.emptyPending = make(map[string]fsm.ISREmptyRecoveryCommand)
	i.emptyRecoveryActive = make(map[string]bool)
	i.proofMu.Unlock()

	if isLeader {
		// Force immediate refresh instead of waiting for ticker
		go i.refreshAllISRs()
	}
}

func (i *ISRManager) ComputeISR(topic string, partition int) []string {
	key := topic + "-" + strconv.Itoa(partition)
	var currentISR []string

	i.mu.RLock()
	metadata := i.fsm.GetPartitionMetadata(key)
	i.mu.RUnlock()

	if metadata == nil {
		return nil
	}
	i.proofMu.Lock()
	partitionLabel := strconv.Itoa(partition)
	if len(metadata.ISR) == 0 {
		since := i.emptyObserved[key]
		if since.IsZero() {
			since = time.Now()
			i.emptyObserved[key] = since
			metrics.EmptyISRMatch.WithLabelValues(topic, partitionLabel).Set(0)
		}
		if required, err := i.fsm.EmptyISRRequiredProofCount(topic, partition); err == nil {
			metrics.EmptyISRRequired.WithLabelValues(topic, partitionLabel).Set(float64(required))
		}
		metrics.EmptyISRAge.WithLabelValues(topic, partitionLabel).Set(time.Since(since).Seconds())
	} else if _, observed := i.emptyObserved[key]; observed {
		delete(i.emptyObserved, key)
		metrics.EmptyISRAge.DeleteLabelValues(topic, partitionLabel)
		metrics.EmptyISRRequired.DeleteLabelValues(topic, partitionLabel)
		metrics.EmptyISRMatch.DeleteLabelValues(topic, partitionLabel)
		metrics.EmptyISRLocalLag.DeleteLabelValues(topic, partitionLabel)
	}
	i.proofMu.Unlock()

	// A heartbeat proves liveness, not log synchronization. Only existing ISR
	// members may remain in ISR; catch-up must explicitly re-admit a replica.
	i.mu.RLock()
	now := time.Now()
	for _, replica := range metadata.ISR {
		if broker := i.fsm.GetBroker(replica); broker != nil && broker.Status != "active" {
			continue
		}
		if i.isBrokerAliveLocked(replica, now) {
			currentISR = append(currentISR, replica)
		}
	}
	i.mu.RUnlock()

	// If we are Raft leader, propose changes if needed
	if i.applier != nil && i.applier.IsLeader() {
		// Once the ISR is empty, only a recovery proof quorum can make
		// progress. Do not append identical partition updates or log every tick.
		if len(currentISR) == 0 && len(metadata.ISR) == 0 {
			return currentISR
		}
		needsUpdate := false

		// 1. Check if ISR count changed
		if len(currentISR) != len(metadata.ISR) {
			needsUpdate = true
		} else {
			// Compare members
			isrMap := make(map[string]bool)
			for _, m := range metadata.ISR {
				isrMap[m] = true
			}
			for _, m := range currentISR {
				if !isrMap[m] {
					needsUpdate = true
					break
				}
			}
		}

		// 2. Check if leader is dead
		leaderAlive := false
		for _, m := range currentISR {
			if m == metadata.Leader {
				leaderAlive = true
				break
			}
		}

		if !leaderAlive || needsUpdate {
			newMetadata := *metadata
			newMetadata.ISR = currentISR

			if !leaderAlive && len(currentISR) > 0 {
				sort.Strings(currentISR)
				newMetadata.Leader = currentISR[0]
				newMetadata.LeaderEpoch++
				util.Info("ISRManager: Failover for %s: %s -> %s", key, metadata.Leader, newMetadata.Leader)
			} else if !leaderAlive && len(currentISR) == 0 {
				util.Warn("ISRManager: No clean leader candidate for %s; partition remains unavailable", key)
			}

			data, err := json.Marshal(newMetadata)
			if err != nil {
				util.Error("ISRManager: Failed to marshal metadata for %s: %v", key, err)
				return currentISR
			}
			// The FSM expects PARTITION:<topic>-<partition>:<json>
			// ApplyCommand(prefix, data) results in "prefix:data"
			payload := []byte(fmt.Sprintf("%s:%s", key, string(data)))
			if err := i.applier.ApplyCommand("PARTITION", payload); err != nil {
				util.Error("ISRManager: Failed to apply ISR update for %s: %v", key, err)
			}
		}
	}

	return currentISR
}

func (i *ISRManager) GetISR(topic string, partition int) []string {
	key := topic + "-" + strconv.Itoa(partition)
	metadata := i.fsm.GetPartitionMetadata(key)
	if metadata == nil {
		return nil
	}
	isr := make([]string, len(metadata.ISR))
	copy(isr, metadata.ISR)
	return isr
}

func (i *ISRManager) HasQuorum(topic string, partition int, minISR int) bool {
	isr := i.GetISR(topic, partition)
	return len(isr) >= minISR
}

func (i *ISRManager) CleanStaleHeartbeats() {
	i.mu.Lock()
	defer i.mu.Unlock()
	now := time.Now()
	for id, last := range i.lastSeen {
		if id != i.brokerID && now.Sub(last) > i.heartbeatTimeout {
			delete(i.lastSeen, id)
		}
	}
	i.proofMu.Lock()
	for key, proofs := range i.emptyProofs {
		for brokerID, received := range proofs {
			if now.Sub(received.receivedAt) > i.heartbeatTimeout {
				delete(proofs, brokerID)
			}
		}
		if len(proofs) == 0 {
			delete(i.emptyProofs, key)
		}
	}
	i.proofMu.Unlock()
}

// Gather only fresh broker-authenticated proofs. Certificate formation and
// the atomic replay quorum run on the dedicated recovery worker.
func (i *ISRManager) tryConsumerDistributedRecovery() error {
	i.proofMu.Lock()
	collect := func(inventory map[string]map[string]receivedEmptyISRProof) []fsm.ISRCatchupProof {
		var result []fsm.ISRCatchupProof
		now := time.Now()
		for key, received := range inventory {
			if !strings.HasPrefix(key, config.ConsumerOffsetsTopicName+"-") {
				continue
			}
			for id, entry := range received {
				if now.Sub(entry.receivedAt) > i.heartbeatTimeout {
					delete(received, id)
					continue
				}
				result = append(result, entry.proof)
				if entry.contradiction != nil {
					result = append(result, *entry.contradiction)
				}
			}
			if len(received) == 0 {
				delete(inventory, key)
			}
		}
		return result
	}
	local := collect(i.consumerPartitionWitnesses)
	replayed := collect(i.emptyProofs)
	readmissions := collect(i.consumerReadmissions)
	i.proofMu.Unlock()
	certificate, ready, err := i.fsm.BuildConsumerPartitionCertificate(local)
	if err != nil {
		return i.recordConsumerCertifiedConflict(config.ConsumerOffsetsTopicName, err)
	}
	if ready {
		data, err := json.Marshal(certificate)
		if err != nil {
			return err
		}
		if err := i.applyRecoveryCommand("CONSUMER_PARTITION_CERTIFICATE", data); err != nil {
			return err
		}
		metrics.EmptyISRProofAttempts.WithLabelValues("partition_certificate_applied").Inc()
		util.Info("consumer partition certificate established: partitions=%d", len(certificate.Partitions))
		return nil
	}
	command, ready, err := i.fsm.BuildConsumerDistributedRecovery(replayed)
	if err != nil {
		return i.recordConsumerCertifiedConflict(config.ConsumerOffsetsTopicName, err)
	}
	if !ready {
		batch, available, err := i.fsm.BuildConsumerDistributedReadmissions(readmissions)
		if err != nil {
			return i.recordConsumerCertifiedConflict(config.ConsumerOffsetsTopicName, err)
		}
		if !available {
			return nil
		}
		data, err := json.Marshal(batch)
		if err != nil {
			return err
		}
		if err := i.applyRecoveryCommand("ISR_CONSUMER_DISTRIBUTED_READMIT", data); err != nil {
			return err
		}
		i.proofMu.Lock()
		for _, pair := range batch.Readmissions {
			delete(i.consumerReadmissions, emptyISRPartitionKey(pair.Receiver))
			metrics.EmptyISRProgress.WithLabelValues(pair.Receiver.Topic, strconv.Itoa(pair.Receiver.Partition)).SetToCurrentTime()
		}
		i.proofMu.Unlock()
		return nil
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if err := i.applyRecoveryCommand("ISR_CONSUMER_DISTRIBUTED_RECOVER", data); err != nil {
		return err
	}
	metrics.EmptyISRProofAttempts.WithLabelValues("distributed_recovery_applied").Inc()
	util.Info("distributed consumer empty ISR recovery applied: partitions=%d", len(command.Partitions))
	i.proofMu.Lock()
	for _, part := range command.Partitions {
		key := part.Topic + "-" + strconv.Itoa(part.Partition)
		delete(i.emptyProofs, key)
		delete(i.emptyPending, key)
		metrics.EmptyISRProgress.WithLabelValues(part.Topic, strconv.Itoa(part.Partition)).SetToCurrentTime()
	}
	i.proofMu.Unlock()
	return nil
}
