package fsm

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
)

type emptyISRProofCandidate struct {
	key             string
	topic           string
	partition       int
	metadata        PartitionMetadata
	definition      topic.Definition
	broker          BrokerInfo
	local           *topic.Partition
	generation      disk.ContentGeneration
	anchor          uint64
	leo             uint64
	compacted       bool
	consumerHistory bool
	readmission     bool
}

var (
	errConsumerEmptyISRCoverage     = errors.New("consumer empty ISR replay lacks committed coverage")
	errConsumerEmptyISRStrictReplay = errors.New("consumer empty ISR strict replay failed")
	errConsumerEmptyISRDisabled     = errors.New("consumer empty ISR proof issuance disabled")
	errConsumerEmptyISRSealed       = errors.New("consumer empty ISR sealed proof awaits fresh authority")
)

// EmptyISRProofErrorReason is a bounded, payload-free reason suitable for
// metrics and broker logs. The full error remains available in local tests.
func EmptyISRProofErrorReason(err error) string {
	switch {
	case errors.Is(err, disk.ErrConsumerHistoryProofUnavailable):
		return "history_evidence"
	case errors.Is(err, disk.ErrStaleContentGeneration):
		return "stale_generation"
	case errors.Is(err, disk.ErrContentPublicationBusy):
		return "local_busy"
	case errors.Is(err, disk.ErrContentGenerationPinned), errors.Is(err, errConsumerEmptyISRSealed):
		return "sealed_generation"
	case errors.Is(err, errConsumerEmptyISRCoverage):
		return "committed_coverage"
	case errors.Is(err, errConsumerEmptyISRStrictReplay):
		return "strict_replay"
	case errors.Is(err, errConsumerEmptyISRDisabled):
		return "disabled"
	case errors.Is(err, errConsumerEmptyISRConflict):
		return "conflict_quarantine"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "unavailable"
	}
}

// BuildEmptyISRRecoveryProofsContext builds complete local prefix proofs
// without holding the FSM transition gates across disk scans.
func (f *BrokerFSM) BuildEmptyISRRecoveryProofsContext(ctx context.Context, brokerID string) ([]ISRCatchupProof, error) {
	return f.buildCertifiedISRProofs(ctx, brokerID, false)
}

func (f *BrokerFSM) BuildConsumerCertifiedReadmissionProofsContext(ctx context.Context, brokerID string) ([]ISRCatchupProof, error) {
	return f.buildCertifiedISRProofs(ctx, brokerID, true)
}

func (f *BrokerFSM) buildCertifiedISRProofs(ctx context.Context, brokerID string, readmission bool) ([]ISRCatchupProof, error) {
	if ctx == nil || brokerID == "" {
		return nil, fmt.Errorf("invalid empty ISR proof builder arguments")
	}
	f.releaseStaleConsumerEmptyISRReplay()
	var partitionProofs []ISRCatchupProof
	var partitionErr error
	if !readmission {
		partitionProofs, partitionErr = f.BuildConsumerPartitionWitnesses(ctx, brokerID)
	}
	candidates, err := f.emptyISRProofCandidates(ctx, brokerID, readmission)
	proofs := make([]ISRCatchupProof, 0, len(candidates))
	firstErr := err
	if firstErr == nil {
		firstErr = partitionErr
	}
	proofs = append(proofs, partitionProofs...)
	var evidenceErr error
	for _, candidate := range candidates {
		if candidate.consumerHistory {
			evidenceErr = f.revalidateCachedConsumerReplay(ctx)
			break
		}
	}
	for _, candidate := range candidates {
		if candidate.consumerHistory && evidenceErr != nil {
			if firstErr == nil {
				firstErr = evidenceErr
			}
			metrics.EmptyISRProofAttempts.WithLabelValues(EmptyISRProofErrorReason(evidenceErr)).Inc()
			continue
		}
		started := time.Now()
		proof, err := f.buildEmptyISRRecoveryProof(ctx, candidate)
		metrics.EmptyISRProofDuration.Observe(time.Since(started).Seconds())
		if err != nil {
			metrics.EmptyISRProofAttempts.WithLabelValues(EmptyISRProofErrorReason(err)).Inc()
			if firstErr == nil {
				firstErr = fmt.Errorf("build empty ISR proof for %s: %w", candidate.key, err)
			}
			continue
		}
		metrics.EmptyISRProofAttempts.WithLabelValues("verified").Inc()
		proofs = append(proofs, proof)
	}
	sort.Slice(proofs, func(i, j int) bool {
		if proofs[i].Topic != proofs[j].Topic {
			return proofs[i].Topic < proofs[j].Topic
		}
		return proofs[i].Partition < proofs[j].Partition
	})
	return proofs, firstErr
}

func (f *BrokerFSM) emptyISRProofCandidates(ctx context.Context, brokerID string, readmission bool) ([]emptyISRProofCandidate, error) {
	unlock, err := lockSourceContext(ctx, &f.transitionMu, &f.materializationMu)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	broker := f.brokers[brokerID]
	topicManager := f.tm
	if broker == nil || broker.Status != "active" || broker.RecoveryProtocol < EmptyISRRecoveryProtocolVersion ||
		broker.IncarnationID == "" || broker.IncarnationEpoch == 0 || topicManager == nil {
		f.mu.RUnlock()
		unlock()
		return nil, nil
	}
	brokerCopy := *broker
	consumerHistory := f.consumerEmptyISRActivated
	if readmission && !consumerHistory {
		f.mu.RUnlock()
		unlock()
		return nil, nil
	}
	type input struct {
		key        string
		metadata   PartitionMetadata
		definition *topic.Definition
	}
	inputs := make([]input, 0)
	for key, metadata := range f.partitionMetadata {
		if metadata == nil || metadata.LocalCommit || !metadata.CommittedHWMKnown ||
			!containsString(metadata.Replicas, brokerID) {
			continue
		}
		copy := *metadata
		copy.Replicas = append([]string(nil), metadata.Replicas...)
		copy.ISR = append([]string(nil), metadata.ISR...)
		copy.RecoveryReplicas = append([]string(nil), metadata.RecoveryReplicas...)
		separator := strings.LastIndex(key, "-")
		if separator <= 0 {
			continue
		}
		if len(metadata.ISR) == len(metadata.Replicas) {
			metrics.EmptyISRLocalLag.DeleteLabelValues(key[:separator], key[separator+1:])
		}
		if readmission {
			if !consumerHistory || key[:separator] != config.ConsumerOffsetsTopicName || len(metadata.ISR) == 0 || len(metadata.ISR) == len(metadata.Replicas) || !containsString(metadata.ISR, metadata.Leader) ||
				(containsString(metadata.ISR, brokerID) && metadata.Leader != brokerID) {
				continue
			}
		} else if len(metadata.ISR) != 0 {
			continue
		}
		inputs = append(inputs, input{key: key, metadata: copy, definition: copyTopicDefinition(f.topicState[key[:separator]])})
	}
	f.mu.RUnlock()
	// These are detached metadata and broker witnesses; the final publication
	// fence rechecks them. Storage generation capture must not hold Raft gates.
	unlock()

	candidates := make([]emptyISRProofCandidate, 0, len(inputs))
	var firstErr error
	for _, input := range inputs {
		separator := strings.LastIndex(input.key, "-")
		partitionID, err := strconv.Atoi(input.key[separator+1:])
		if err != nil || input.definition == nil || input.definition.LifecycleEpoch != input.metadata.LifecycleEpoch {
			continue
		}
		topicName := input.key[:separator]
		localTopic := topicManager.GetTopic(topicName)
		if localTopic == nil || !reflect.DeepEqual(localTopic.Definition(), *input.definition) {
			continue
		}
		partition, err := localTopic.GetPartition(partitionID)
		if err != nil || partition.BootstrapPending() || partition.SnapshotRecoveryPending() || partition.RecoveryError() != nil {
			continue
		}
		leo := partition.NextOffset()
		lag := uint64(0)
		if leo < input.metadata.CommittedHWM {
			lag = input.metadata.CommittedHWM - leo
		}
		metrics.EmptyISRLocalLag.WithLabelValues(topicName, strconv.Itoa(partitionID)).Set(float64(lag))
		if leo < input.metadata.CommittedHWM || partition.GetHWM() != input.metadata.CommittedHWM {
			continue
		}
		if readmission && (leo != input.metadata.CommittedHWM || (input.metadata.Leader != brokerID && !partition.ReplicaCatchupVerified(input.metadata.LeaderEpoch, input.metadata.LifecycleEpoch, input.metadata.CommittedHWM))) {
			continue
		}
		generation, err := partition.CaptureReplicaContentGeneration(ctx)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("capture content generation for %s: %w", input.key, err)
			}
			continue
		}
		anchor, err := partition.ReplicaFirstOffsetContext(ctx)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("read first offset for %s: %w", input.key, err)
			}
			continue
		}
		if anchor > input.metadata.CommittedHWM {
			continue
		}
		compacted := config.HasCleanupPolicy(input.definition.Policy.CleanupPolicy, config.CleanupPolicyCompact)
		if readmission && !compacted {
			continue
		}
		candidates = append(candidates, emptyISRProofCandidate{
			key: input.key, topic: topicName, partition: partitionID, metadata: input.metadata,
			definition: *input.definition, broker: brokerCopy, local: partition, generation: generation, anchor: anchor, leo: leo,
			compacted:       compacted,
			consumerHistory: consumerHistory && topicName == config.ConsumerOffsetsTopicName && compacted,
			readmission:     readmission,
		})
	}
	return candidates, firstErr
}

func (f *BrokerFSM) buildEmptyISRRecoveryProof(ctx context.Context, candidate emptyISRProofCandidate) (ISRCatchupProof, error) {
	proof := ISRCatchupProof{
		Topic: candidate.topic, Partition: candidate.partition, BrokerID: candidate.broker.ID,
		CommittedHWM: candidate.metadata.CommittedHWM, LocalLEO: candidate.metadata.CommittedHWM, LocalHWM: candidate.metadata.CommittedHWM,
		LeaderEpoch: candidate.metadata.LeaderEpoch, LifecycleEpoch: candidate.metadata.LifecycleEpoch,
		IncarnationID: candidate.broker.IncarnationID, IncarnationEpoch: candidate.broker.IncarnationEpoch,
		ConsumerReadmission: candidate.readmission,
	}
	if candidate.consumerHistory {
		return f.buildConsumerEmptyISRProof(ctx, candidate, proof)
	}
	if !candidate.compacted {
		lineage, err := candidate.local.ReplicaLineagePrefixContext(ctx, candidate.metadata.CommittedHWM)
		if err == nil {
			proof.RecoveryProtocol = IndexedRecoveryProtocolVersion
			proof.LineagePrefix = &lineage
			return proof, f.finishEmptyISRProof(ctx, candidate, "")
		}
		if !errors.Is(err, disk.ErrLineageUnsupported) {
			return ISRCatchupProof{}, err
		}
	}
	retained, err := candidate.local.ReplicaRetainedPrefixContext(ctx, candidate.anchor, candidate.metadata.CommittedHWM)
	if err != nil {
		return ISRCatchupProof{}, err
	}
	if retained.ContentGeneration != candidate.generation {
		return ISRCatchupProof{}, disk.ErrStaleContentGeneration
	}
	if !candidate.compacted && !retained.UsedMarkedAuthority {
		return ISRCatchupProof{}, fmt.Errorf("unsupported lineage lacks marked retained authority")
	}
	proof.RecoveryProtocol = BootstrapRecoveryProtocolVersion
	proof.RetainedPrefix = &retained.Proof
	return proof, f.finishEmptyISRProof(ctx, candidate, "")
}

func (f *BrokerFSM) finishEmptyISRProof(ctx context.Context, candidate emptyISRProofCandidate, expectedAuthority string) error {
	hwm := candidate.metadata.CommittedHWM
	var prepared *topic.ReplicaRollbackPreparation
	if candidate.leo > hwm {
		// Prepare from the same committed prefix certified by the proof without
		// holding the FSM gates during the disk scan.
		var err error
		prepared, err = candidate.local.PrepareReplicaRollbackContext(ctx, hwm, candidate.leo, nil, 0)
		if err != nil {
			return err
		}
	}
	unlock, err := lockSourceContext(ctx, &f.transitionMu, &f.materializationMu)
	if err != nil {
		return err
	}
	defer unlock()
	f.mu.RLock()
	metadata := f.partitionMetadata[candidate.key]
	broker := f.brokers[candidate.broker.ID]
	definition := f.topicState[candidate.topic]
	topicManager := f.tm
	valid := metadata != nil && broker != nil && definition != nil && topicManager != nil &&
		sameEmptyISRProofMetadata(*metadata, candidate.metadata) && sameEmptyISRBroker(*broker, candidate.broker) && reflect.DeepEqual(*definition, candidate.definition)
	if valid && expectedAuthority != "" {
		authority, _, err := f.consumerEmptyISRAuthorityLocked()
		valid = err == nil && authority == expectedAuthority
	}
	f.mu.RUnlock()
	if !valid {
		return fmt.Errorf("empty ISR proof authority changed")
	}
	localTopic := topicManager.GetTopic(candidate.topic)
	if localTopic == nil || !reflect.DeepEqual(localTopic.Definition(), candidate.definition) {
		return fmt.Errorf("empty ISR local topic changed")
	}
	partition, err := localTopic.GetPartition(candidate.partition)
	if err != nil || partition != candidate.local || !partition.TryReplicaProofBoundary(candidate.leo, hwm) {
		return fmt.Errorf("empty ISR local partition changed")
	}
	if prepared != nil {
		if err := partition.CheckReplicaContentGeneration(ctx, candidate.generation); err != nil {
			return err
		}
		// Empty ISR, the authoritative HWM and the prepared storage generation
		// still agree. Trim only the speculative suffix before publishing proof.
		return partition.TruncatePreparedReplicaTailContext(ctx, prepared, hwm)
	}
	return disk.TryPublishIfContentGenerations([]disk.ContentGeneration{candidate.generation}, func() {})
}

func sameEmptyISRProofMetadata(current, captured PartitionMetadata) bool {
	return current.Leader == captured.Leader && current.LeaderEpoch == captured.LeaderEpoch &&
		current.ISRRevision == captured.ISRRevision && current.LocalCommit == captured.LocalCommit &&
		current.CommittedHWM == captured.CommittedHWM && current.CommittedHWMKnown == captured.CommittedHWMKnown &&
		current.PartitionCount == captured.PartitionCount && current.Idempotent == captured.Idempotent &&
		current.LifecycleEpoch == captured.LifecycleEpoch && slices.Equal(current.Replicas, captured.Replicas) &&
		slices.Equal(current.ISR, captured.ISR) && slices.Equal(current.RecoveryReplicas, captured.RecoveryReplicas)
}

func sameEmptyISRBroker(current, captured BrokerInfo) bool {
	return current.ID == captured.ID && current.Status == captured.Status &&
		current.IncarnationID == captured.IncarnationID && current.IncarnationEpoch == captured.IncarnationEpoch &&
		current.RecoveryProtocol == captured.RecoveryProtocol
}

func (f *BrokerFSM) buildConsumerEmptyISRProof(ctx context.Context, candidate emptyISRProofCandidate, proof ISRCatchupProof) (ISRCatchupProof, error) {
	if f.consumerEmptyISRProofDisabled.Load() && !candidate.readmission {
		return ISRCatchupProof{}, errConsumerEmptyISRDisabled
	}
	if candidate.readmission && f.ConsumerDistributedRecovery() && !f.ConsumerPartitionCertificateCurrent() {
		return ISRCatchupProof{}, errConsumerEmptyISRCoverage
	}
	if candidate.anchor != 0 {
		return ISRCatchupProof{}, disk.ErrConsumerHistoryProofUnavailable
	}
	// Repair only the speculative tail under the existing checked fence.
	// Its generation changes, so certify the resulting state on a fresh turn.
	if candidate.leo > candidate.metadata.CommittedHWM {
		if err := f.finishEmptyISRProof(ctx, candidate, ""); err != nil {
			return ISRCatchupProof{}, err
		}
		return ISRCatchupProof{}, disk.ErrStaleContentGeneration
	}
	if !f.consumerEmptyISRScanMu.TryLock() {
		return ISRCatchupProof{}, fmt.Errorf("consumer empty ISR replay already running")
	}
	defer f.consumerEmptyISRScanMu.Unlock()
	replay := f.consumerEmptyISRReplay
	if replay == nil || f.checkConsumerEmptyISRReplay(ctx, replay) != nil || replay.distributed && replay.reader.partitions[candidate.partition].partition != candidate.local {
		var sealed *consumerEmptyISRReplayResult
		if replay != nil && replay.pin != nil {
			// Coordinator recovery can finish after publication. Keep the
			// physical pin and renew local tokens only for the same proof.
			sealed = replay
		} else {
			f.consumerEmptyISRReplay = nil
		}
		f.mu.RLock()
		authority, _, authorityErr := f.consumerEmptyISRAuthorityLocked()
		if authorityErr == nil && authority == f.consumerEmptyISRConflictAuthority {
			authorityErr = errConsumerEmptyISRConflict
		}
		f.mu.RUnlock()
		if authorityErr != nil {
			return ISRCatchupProof{}, authorityErr
		}
		failure := &f.consumerEmptyISRFailure
		if failure.authority != authority {
			*failure = consumerEmptyISRFailure{authority: authority}
		}
		if time.Now().Before(failure.retryAt) {
			return ISRCatchupProof{}, failure.err
		}
		var err error
		if f.ConsumerDistributedRecovery() {
			replay, err = f.buildDistributedConsumerReplay(ctx, candidate.broker.ID)
		} else {
			replay, err = f.buildConsumerEmptyISRReplay(ctx)
		}
		if err == nil && sealed != nil && !replay.renewPinnedWitness(sealed) {
			err = errConsumerEmptyISRSealed
		}
		if err != nil {
			failure.err = err
			failure.delay = min(8*time.Second, max(time.Second, 2*failure.delay))
			// #nosec G404 -- Retry jitter is not security-sensitive randomness.
			failure.retryAt = time.Now().Add(failure.delay + time.Duration(rand.Int64N(int64(failure.delay/4))))
			return ISRCatchupProof{}, err
		}
		*failure = consumerEmptyISRFailure{}
		f.consumerEmptyISRReplay = replay
		f.consumerEmptyISRCache = replay
	}
	if replay.reader.partitions[candidate.partition].generation != candidate.generation {
		return ISRCatchupProof{}, disk.ErrStaleContentGeneration
	}
	retained, ok := replay.retained[candidate.partition]
	if !ok {
		result, err := candidate.local.ReplicaRetainedPrefixContext(ctx, 0, candidate.metadata.CommittedHWM)
		if err != nil {
			return ISRCatchupProof{}, err
		}
		if result.ContentGeneration != candidate.generation {
			return ISRCatchupProof{}, disk.ErrStaleContentGeneration
		}
		retained = result.Proof
		retained.HistoryDigest = replay.history[candidate.partition]
		replay.retained[candidate.partition] = retained
	}
	proof.RecoveryProtocol = ConsumerEmptyISRRecoveryProtocolVersion
	proof.RetainedPrefix = &retained
	copy := replay.proof
	proof.ConsumerHistory = &copy
	if err := f.checkConsumerEmptyISRReplay(ctx, replay); err != nil {
		return ISRCatchupProof{}, err
	}
	if err := f.finishEmptyISRProof(ctx, candidate, replay.proof.AuthorityDigest); err != nil {
		return ISRCatchupProof{}, err
	}
	return proof, nil
}

func (f *BrokerFSM) SetConsumerEmptyISRProofEnabled(enabled bool) {
	f.consumerEmptyISRProofDisabled.Store(!enabled)
}

type consumerEmptyISRFailure struct {
	authority string
	err       error
	delay     time.Duration
	retryAt   time.Time
}
