package fsm

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"reflect"
	"strconv"
	"time"

	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
)

type consumerPartitionLocalWitness struct {
	proof   ISRCatchupProof
	input   consumerEmptyISRReplayPartition
	pin     *disk.ContentGenerationPin
	revoked bool
}

func captureConsumerReplayPartition(ctx context.Context, local *topic.Topic, partition int, m PartitionMetadata) (consumerEmptyISRReplayPartition, error) {
	p, err := local.GetPartition(partition)
	if err != nil || p.GetHWM() != m.CommittedHWM || p.NextOffset() < m.CommittedHWM ||
		p.BootstrapPending() || p.SnapshotRecoveryPending() || p.RecoveryError() != nil {
		return consumerEmptyISRReplayPartition{}, fmt.Errorf("%w at partition %d", errConsumerEmptyISRCoverage, partition)
	}
	generation, err := p.CaptureReplicaContentGeneration(ctx)
	if err != nil {
		return consumerEmptyISRReplayPartition{}, err
	}
	var visibility topic.ConsumerHistoryVisibility
	err = p.WithReadViewContext(ctx, func(view *topic.PartitionReadView) error {
		if view.FirstOffset() != 0 || view.CommittedEnd() != m.CommittedHWM {
			return fmt.Errorf("consumer partition proof requires complete committed history")
		}
		var ok bool
		visibility, ok = view.ConsumerHistoryVisibility()
		if !ok {
			return fmt.Errorf("consumer partition transaction visibility unavailable")
		}
		return nil
	})
	return consumerEmptyISRReplayPartition{partition: p, generation: generation, visibility: visibility, end: m.CommittedHWM}, err
}

// BuildConsumerPartitionWitnesses operates independently of global replay.
// A remote empty partition can therefore obtain its own certificate without
// waiting for any other partition's ISR to be recovered.
func (f *BrokerFSM) BuildConsumerPartitionWitnesses(ctx context.Context, brokerID string) ([]ISRCatchupProof, error) {
	if !f.consumerPartitionWitnessMu.TryLock() {
		return nil, nil
	}
	defer f.consumerPartitionWitnessMu.Unlock()
	f.mu.RLock()
	if !f.consumerDistributedRecoveryNeededLocked() && len(f.consumerPartitionWitnesses) == 0 {
		f.consumerPartitionFailures = nil
		f.mu.RUnlock()
		return nil, nil
	}
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	certificate := f.consumerPartitionCertificateLocked(authority)
	tm, cd := f.tm, f.cd
	def := copyTopicDefinition(f.topicState[consumerOffsets])
	broker := f.brokers[brokerID]
	blocked := authority == f.consumerEmptyISRConflictAuthority || !f.consumerDistributedRecoveryLocked()
	var b BrokerInfo
	if broker != nil {
		b = *broker
	}
	f.mu.RUnlock()
	needsRecovery := false
	for _, m := range metadata {
		needsRecovery = needsRecovery || len(m.ISR) < len(m.Replicas) || len(m.RecoveryReplicas) != 0
	}
	for p, witness := range f.consumerPartitionWitnesses {
		if err != nil || blocked || !needsRecovery || p >= len(metadata) || !containsString(metadata[p].Replicas, brokerID) {
			witness.pin.Release()
			delete(f.consumerPartitionWitnesses, p)
		} else if witness.proof.ConsumerHistory.AuthorityDigest != authority {
			witness.pin.Release()
			witness.pin, witness.revoked = nil, true
		}
	}
	if !needsRecovery || blocked {
		f.consumerPartitionFailures = nil
	}
	if err != nil || blocked || !needsRecovery || tm == nil || cd == nil || def == nil || b.Status != "active" || !consumerEmptyISRCapable(&b) {
		return nil, err
	}
	// With issuance disabled, still certify healthy partitions for normal
	// readmission after activation, but do not recover an empty ISR.
	if f.consumerEmptyISRProofDisabled.Load() {
		for _, m := range metadata {
			if len(m.ISR) == 0 {
				return nil, errConsumerEmptyISRDisabled
			}
		}
	}
	local := tm.GetTopic(consumerOffsets)
	if local == nil || !reflect.DeepEqual(local.Definition(), *def) {
		return nil, errConsumerEmptyISRCoverage
	}
	if f.consumerPartitionWitnesses == nil {
		f.consumerPartitionWitnesses = make(map[int]*consumerPartitionLocalWitness)
	}
	reader := &consumerEmptyISRReplayReader{ctx: ctx, partitions: make([]consumerEmptyISRReplayPartition, len(metadata)), started: time.Now()}

	if f.consumerPartitionFailures == nil {
		f.consumerPartitionFailures = make(map[int]consumerEmptyISRFailure)
	}
	var proofs []ISRCatchupProof
	var firstErr error
	fail := func(p int, err error) {
		if firstErr == nil {
			firstErr = err
		}
		failure := f.consumerPartitionFailures[p]
		if failure.authority != authority {
			failure = consumerEmptyISRFailure{authority: authority}
		}
		failure.err = err
		failure.delay = min(8*time.Second, max(time.Second, 2*failure.delay))
		// #nosec G404 -- Recovery retry jitter is not security-sensitive.
		failure.retryAt = time.Now().Add(failure.delay + time.Duration(rand.Int64N(int64(failure.delay/4))))
		f.consumerPartitionFailures[p] = failure
		metrics.EmptyISRProofAttempts.WithLabelValues("partition_" + EmptyISRProofErrorReason(err)).Inc()
	}
	for p, m := range metadata {
		if !containsString(m.Replicas, brokerID) || len(m.ISR) != 0 && (m.Leader != brokerID || !containsString(m.ISR, brokerID)) {
			continue
		}
		if failure := f.consumerPartitionFailures[p]; failure.authority == authority && time.Now().Before(failure.retryAt) {
			if firstErr == nil {
				firstErr = failure.err
			}
			continue
		}
		if cd.PendingConsumerLogRepair(p) != 0 {
			fail(p, errConsumerEmptyISRCoverage)
			continue
		}
		input, err := captureConsumerReplayPartition(ctx, local, p, m)
		if err != nil {
			fail(p, err)
			continue
		}
		if len(m.ISR) == 0 && input.partition.NextOffset() != input.end {
			continue // The existing fenced speculative-tail repair runs below.
		}
		old := f.consumerPartitionWitnesses[p]
		if certificate != nil && old != nil && old.pin != nil && !old.revoked &&
			input.sameCut(old.input) && old.proof.ConsumerHistory.AuthorityDigest == authority &&
			emptyISRProofIdentity(old.proof) == emptyISRProofIdentity(certificate.Partitions[p][0]) {
			// Raft already holds this partition certificate. Reissuing the
			// identical local vote wastes companion reads and contention.
			// Keep the sealed source witness; each certified transfer and
			// full replay vote independently checks the actual evidence.
			// A changed local cut, visibility or contradictory identity still
			// takes the checked witness-building path.
			delete(f.consumerPartitionFailures, p)
			metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_certificate_reused").Inc()
			continue
		}
		if old != nil && input.sameCut(old.input) && old.proof.ConsumerHistory.AuthorityDigest == authority {
			// Recheck durable generation and proof evidence even on a warm scan.
			digest, generation, err := input.partition.ReplicaConsumerHistoryDigestPaced(ctx, 0, input.end, 8<<20)
			if err == nil && generation == input.generation && digest == old.proof.RetainedPrefix.HistoryDigest {
				old.revoked = false
				delete(f.consumerPartitionFailures, p)
				metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_witness_reused").Inc()
				proofs = append(proofs, old.proof)
				continue
			}
			old.revoked = true
			fail(p, disk.ErrConsumerHistoryProofUnavailable)
			continue
		}
		if old != nil && old.pin != nil {
			// A published witness cannot be replaced under the same cut.
			// Re-evaluate the raw/visibility evidence; the sealed content
			// generation and local witness identity must remain unchanged.
			if !input.samePrefix(old.input) {
				old.revoked = true
				fail(p, disk.ErrStaleContentGeneration)
				continue
			}
		}
		history, generation, err := input.partition.ReplicaConsumerHistoryDigestPaced(ctx, 0, input.end, 8<<20)
		if err != nil || generation != input.generation {
			if old != nil {
				old.revoked = true
			}
			fail(p, disk.ErrConsumerHistoryProofUnavailable)
			continue
		}
		reader.cacheBytes = 0
		for partition, existing := range f.consumerPartitionWitnesses {
			if partition != p {
				reader.cacheBytes += existing.input.cacheBytes
			}
		}
		reader.partitions[p] = input
		var previous consumerEmptyISRReplayPartition
		if old != nil {
			previous = old.input
		}
		if err := reader.validatePartition(p, previous); err != nil {
			if old != nil {
				old.revoked = true
			}
			fail(p, err)
			continue
		}
		input = reader.partitions[p]
		var prefix disk.RetainedPrefix
		var localID string
		if old != nil && old.pin != nil {
			prefix = *old.proof.RetainedPrefix
			localID = old.proof.ConsumerHistory.LocalWitnessID
			if history != prefix.HistoryDigest {
				old.revoked = true
				fail(p, disk.ErrConsumerHistoryProofUnavailable)
				continue
			}
			// A newly observed contradictory raw witness is published with
			// the same sealed generation so Raft can quarantine the cut.
		} else {
			retained, err := input.partition.ReplicaRetainedPrefixContext(ctx, 0, input.end)
			if err != nil || retained.ContentGeneration != input.generation {
				fail(p, disk.ErrStaleContentGeneration)
				continue
			}
			prefix = retained.Proof
			prefix.HistoryDigest = history
			var token [32]byte
			if _, err := cryptorand.Read(token[:]); err != nil {
				return proofs, err
			}
			localID = hex.EncodeToString(token[:])
		}
		leo := input.partition.NextOffset()
		proof := ISRCatchupProof{
			Topic: consumerOffsets, Partition: p, BrokerID: b.ID, IncarnationID: b.IncarnationID, IncarnationEpoch: b.IncarnationEpoch,
			CommittedHWM: input.end, LocalHWM: input.end, LocalLEO: leo, LeaderEpoch: m.LeaderEpoch, LifecycleEpoch: m.LifecycleEpoch,
			RecoveryProtocol: ConsumerEmptyISRRecoveryProtocolVersion, RetainedPrefix: &prefix,
			ConsumerHistory: &ConsumerEmptyISRProof{AuthorityDigest: authority, HistoryVectorDigest: history, ReplayDigest: input.rawDigest, LocalWitnessID: localID, PartitionOnly: true},
		}
		if err := f.ValidateConsumerPartitionWitness(proof); err != nil {
			fail(p, err)
			continue
		}
		witness := &consumerPartitionLocalWitness{proof: proof, input: input}
		if old != nil {
			witness.pin = old.pin
		}
		f.consumerPartitionWitnesses[p] = witness
		delete(f.consumerPartitionFailures, p)
		metrics.EmptyISRProofAttempts.WithLabelValues("partition_witness_verified").Inc()
		proofs = append(proofs, proof)
	}
	return proofs, firstErr
}

func (f *BrokerFSM) consumerPartitionWitnessStillLocal(proof ISRCatchupProof) bool {
	if !f.consumerPartitionWitnessMu.TryLock() {
		return false
	}
	defer f.consumerPartitionWitnessMu.Unlock()
	local := f.consumerPartitionWitnesses[proof.Partition]
	if local == nil || local.revoked || local.proof.ConsumerHistory.LocalWitnessID != proof.ConsumerHistory.LocalWitnessID ||
		emptyISRProofIdentity(local.proof) != emptyISRProofIdentity(proof) || !f.mu.TryRLock() {
		return false
	}
	defer f.mu.RUnlock()
	if f.validateConsumerPartitionWitnessLocked(proof) != nil {
		return false
	}
	if f.consumerEmptyISRProofDisabled.Load() && f.consumerDistributedHasEmptyISRLocked() {
		return false
	}
	meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(proof.Partition)]
	input := local.input
	if !input.partition.TryCheckConsumerHistoryVisibility(input.visibility, input.end, len(meta.ISR) == 0) {
		return false
	}
	tokens := []disk.ContentGeneration{input.generation}
	if local.pin == nil {
		pin, err := disk.TryPinContentGenerations(tokens)
		if err != nil {
			return false
		}
		local.pin = pin
	} else if disk.TryPublishIfContentGenerations(tokens, func() {}) != nil {
		return false
	}
	return true
}
