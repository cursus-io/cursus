package fsm

import (
	"context"
	"fmt"
	"strconv"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/types"
)

const consumerOffsets = config.ConsumerOffsetsTopicName

// ConsumerPartitionCertificate binds each partition's independently verified
// original history and raw transaction witness to one replicated authority cut.
// Empty ISR partitions require a replica majority and min ISR. Healthy
// partitions use the current in-ISR leader's certified committed prefix.
type ConsumerPartitionCertificate struct {
	Authority  string              `json:"authority"`
	Partitions [][]ISRCatchupProof `json:"partitions"`
}

func (f *BrokerFSM) consumerDistributedRecoveryLocked() bool {
	if !f.consumerEmptyISRActivated {
		return false
	}
	def := f.topicState[consumerOffsets]
	if def == nil || def.Partitions < 2 {
		return false
	}
	first := f.partitionMetadata[consumerOffsets+"-0"]
	if first == nil {
		return false
	}
	for p := 1; p < def.Partitions; p++ {
		meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(p)]
		if meta != nil && !sameStringSet(first.Replicas, meta.Replicas) {
			return true
		}
	}
	return false
}

func (f *BrokerFSM) ConsumerDistributedRecovery() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.consumerDistributedRecoveryLocked()
}

func (f *BrokerFSM) ConsumerDistributedRecoveryNeeded() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.consumerDistributedRecoveryNeededLocked()
}

func (f *BrokerFSM) consumerDistributedRecoveryNeededLocked() bool {
	if !f.consumerDistributedRecoveryLocked() {
		return false
	}
	def := f.topicState[consumerOffsets]
	for p := 0; p < def.Partitions; p++ {
		m := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(p)]
		if m != nil && (len(m.ISR) < len(m.Replicas) || len(m.RecoveryReplicas) != 0) {
			return true
		}
	}
	return false
}

func (f *BrokerFSM) ValidateConsumerPartitionWitness(proof ISRCatchupProof) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.validateConsumerPartitionWitnessLocked(proof)
}

func (f *BrokerFSM) validateConsumerPartitionWitnessLocked(proof ISRCatchupProof) error {
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil || !f.consumerDistributedRecoveryLocked() || proof.Partition < 0 || proof.Partition >= len(metadata) {
		return fmt.Errorf("invalid consumer partition witness authority")
	}
	return f.validateConsumerPartitionWitnessAtLocked(proof, authority, metadata[proof.Partition])
}

func (f *BrokerFSM) validateConsumerPartitionWitnessAtLocked(proof ISRCatchupProof, authority string, meta PartitionMetadata) error {
	if proof.Topic != consumerOffsets || proof.ConsumerHistory == nil ||
		!proof.ConsumerHistory.PartitionOnly || proof.ConsumerReadmission || proof.Partition < 0 {
		return fmt.Errorf("invalid consumer partition witness")
	}
	broker := f.brokers[proof.BrokerID]
	if authority != proof.ConsumerHistory.AuthorityDigest || authority == f.consumerEmptyISRConflictAuthority ||
		broker == nil || broker.Status != "active" || !consumerEmptyISRCapable(broker) ||
		!containsString(meta.Replicas, proof.BrokerID) || broker.IncarnationID != proof.IncarnationID ||
		broker.IncarnationEpoch != proof.IncarnationEpoch || proof.CommittedHWM != meta.CommittedHWM ||
		proof.LocalHWM != meta.CommittedHWM || proof.LocalLEO < meta.CommittedHWM ||
		proof.LeaderEpoch != meta.LeaderEpoch || proof.LifecycleEpoch != meta.LifecycleEpoch {
		return fmt.Errorf("stale consumer partition witness")
	}
	if len(meta.ISR) == 0 {
		if proof.LocalLEO != meta.CommittedHWM {
			return fmt.Errorf("consumer partition witness has an uncommitted tail")
		}
	} else if proof.BrokerID != meta.Leader || !containsString(meta.ISR, proof.BrokerID) {
		return fmt.Errorf("consumer partition witness is not the current ISR leader")
	}
	if err := validateEmptyISRPrefix(proof, meta.CommittedHWM); err != nil {
		return err
	}
	if proof.ConsumerHistory.HistoryVectorDigest != proof.RetainedPrefix.HistoryDigest {
		return fmt.Errorf("consumer partition history digest mismatch")
	}
	return nil
}

func (f *BrokerFSM) consumerPartitionQuorumLocked(meta PartitionMetadata) int {
	if len(meta.ISR) != 0 {
		return 1
	}
	minimum, _ := f.effectiveMinISRLocked(consumerOffsets)
	return emptyISRRequiredProofs(minimum, len(meta.Replicas), true)
}

func (f *BrokerFSM) ConsumerPartitionCertificateCurrent() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	return err == nil && f.consumerPartitionCertificateLocked(authority) != nil
}

func (f *BrokerFSM) consumerPartitionCertificateLocked(authority string) *ConsumerPartitionCertificate {
	c := f.consumerDistributedCertificate
	if c == nil || c.Authority != authority || authority == f.consumerEmptyISRConflictAuthority {
		return nil
	}
	return c
}

// BuildConsumerPartitionCertificate uses only proofs from each partition's
// assigned replicas. Physical retained layouts can differ. A same-history
// contradiction quarantines the authority even if a matching majority exists.
func (f *BrokerFSM) BuildConsumerPartitionCertificate(proofs []ISRCatchupProof) (ConsumerPartitionCertificate, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil || !f.consumerDistributedRecoveryLocked() || authority == f.consumerEmptyISRConflictAuthority {
		return ConsumerPartitionCertificate{}, false, nil
	}
	c := ConsumerPartitionCertificate{Authority: authority, Partitions: make([][]ISRCatchupProof, len(metadata))}
	byPartition := make([][]ISRCatchupProof, len(metadata))
	if existing := f.consumerPartitionCertificateLocked(authority); existing != nil {
		for _, partition := range existing.Partitions {
			proofs = append(proofs, partition...)
		}
	}
	for _, proof := range proofs {
		if proof.Partition >= 0 && proof.Partition < len(metadata) && f.validateConsumerPartitionWitnessAtLocked(proof, authority, metadata[proof.Partition]) == nil {
			byPartition[proof.Partition] = append(byPartition[proof.Partition], proof)
		}
	}
	ready := true
	for p, meta := range metadata {
		byBroker := make(map[string]ISRCatchupProof)
		byHistory := make(map[string]ISRCatchupProof)
		groups := make(map[string]map[string]ISRCatchupProof)
		for _, proof := range byPartition[p] {
			if old, ok := byBroker[proof.BrokerID]; ok && consumerEmptyISRConflictReason(old, proof) != "" {
				return ConsumerPartitionCertificate{}, false, &ConsumerEmptyISRConflictError{First: old, Second: proof}
			}
			history := proof.RetainedPrefix.HistoryDigest
			if old, ok := byHistory[history]; ok && consumerEmptyISRConflictReason(old, proof) != "" {
				return ConsumerPartitionCertificate{}, false, &ConsumerEmptyISRConflictError{First: old, Second: proof}
			}
			byBroker[proof.BrokerID], byHistory[history] = proof, proof
			identity := emptyISRProofIdentity(proof)
			if groups[identity] == nil {
				groups[identity] = make(map[string]ISRCatchupProof)
			}
			groups[identity][proof.BrokerID] = proof
		}
		required := f.consumerPartitionQuorumLocked(meta)
		matching := 0
		var selected map[string]ISRCatchupProof
		for _, group := range groups {
			matching = max(matching, len(group))
			if len(group) >= required {
				if selected != nil {
					return ConsumerPartitionCertificate{}, false, fmt.Errorf("conflicting consumer partition quorums")
				}
				selected = group
			}
		}
		if len(meta.ISR) == 0 {
			metrics.EmptyISRRequired.WithLabelValues(consumerOffsets, strconv.Itoa(p)).Set(float64(required))
			metrics.EmptyISRMatch.WithLabelValues(consumerOffsets, strconv.Itoa(p)).Set(float64(matching))
		}
		if selected == nil {
			ready = false
			continue
		}
		for _, broker := range meta.Replicas {
			if proof, ok := selected[broker]; ok {
				c.Partitions[p] = append(c.Partitions[p], proof)
				if len(c.Partitions[p]) == required {
					break
				}
			}
		}
	}
	return c, ready && f.consumerPartitionCertificateLocked(authority) == nil, nil
}

func (f *BrokerFSM) validateConsumerPartitionCertificateLocked(c *ConsumerPartitionCertificate) error {
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil || !f.consumerDistributedRecoveryLocked() || c == nil || c.Authority != authority || len(c.Partitions) != len(metadata) {
		return fmt.Errorf("stale consumer partition certificate")
	}
	for p, meta := range metadata {
		proofs := c.Partitions[p]
		if len(proofs) != f.consumerPartitionQuorumLocked(meta) {
			return fmt.Errorf("consumer partition certificate quorum mismatch")
		}
		order := 0
		for _, proof := range proofs {
			if proof.Partition != p || f.validateConsumerPartitionWitnessAtLocked(proof, authority, meta) != nil || emptyISRProofIdentity(proof) != emptyISRProofIdentity(proofs[0]) {
				return fmt.Errorf("invalid consumer partition certificate witness")
			}
			for order < len(meta.Replicas) && meta.Replicas[order] != proof.BrokerID {
				order++
			}
			if order == len(meta.Replicas) {
				return fmt.Errorf("consumer partition certificate replica order mismatch")
			}
			order++
		}
	}
	return nil
}

func (f *BrokerFSM) applyConsumerPartitionCertificate(data string) interface{} {
	var c ConsumerPartitionCertificate
	if err := decodeStrictJSON([]byte(data), &c); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validateConsumerPartitionCertificateLocked(&c); err != nil {
		return err
	}
	if old := f.consumerPartitionCertificateLocked(c.Authority); old != nil {
		// Once published, retain the same source witnesses until the authority
		// changes. A different certificate must never silently replace it.
		if oldID, _ := digestEmptyISRValue(old); oldID != mustConsumerCertificateDigest(&c) {
			return fmt.Errorf("consumer partition certificate already established")
		}
		return nil
	}
	f.consumerDistributedCertificate = &c
	return nil
}

func mustConsumerCertificateDigest(c *ConsumerPartitionCertificate) string {
	digest, _ := digestEmptyISRValue(c)
	return digest
}

func (c *ConsumerPartitionCertificate) historyVector() (string, error) {
	history := make([]string, len(c.Partitions))
	for p, proofs := range c.Partitions {
		if len(proofs) == 0 || proofs[0].RetainedPrefix == nil {
			return "", fmt.Errorf("missing consumer partition certificate")
		}
		history[p] = proofs[0].RetainedPrefix.HistoryDigest
	}
	return digestEmptyISRValue(history)
}

// ConsumerCertifiedReplaySource is an immutable detached view from a source
// included in the current partition certificate. It owns its staging lease.
type ConsumerCertifiedReplaySource interface {
	ReadCommittedConsumerMetadata(string, int, uint64, int) ([]types.Message, error)
	ReadRawConsumerHistory(int, uint64, int) ([]types.Message, error)
	ConsumerRawVisible(int, types.Message) (bool, error)
	ConsumerHistoryIdentity(int) (string, error)
	Close() error
}

type ConsumerCertifiedReplayProvider func(context.Context, []PartitionMetadata, *ConsumerPartitionCertificate, []int) (ConsumerCertifiedReplaySource, error)

func (f *BrokerFSM) SetConsumerCertifiedReplayProvider(provider ConsumerCertifiedReplayProvider) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.consumerCertifiedReplayProvider = provider
}

// ConsumerPartitionSourceWitness authorizes a detached transfer only from a
// selected certificate source at the exact fixed committed cut.
func (f *BrokerFSM) consumerPartitionSourceWitnessLocked(request BootstrapBeginRequest) (ISRCatchupProof, bool) {
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil || authority != request.RecoveryAuthority {
		return ISRCatchupProof{}, false
	}
	c := f.consumerPartitionCertificateLocked(request.RecoveryAuthority)
	if c == nil || request.Partition < 0 || request.Partition >= len(c.Partitions) {
		return ISRCatchupProof{}, false
	}
	for _, proof := range c.Partitions[request.Partition] {
		if proof.BrokerID == request.Source.BrokerID && proof.IncarnationID == request.Source.IncarnationID &&
			proof.IncarnationEpoch == request.Source.IncarnationEpoch && proof.CommittedHWM == request.FixedEnd {
			return proof, true
		}
	}
	return ISRCatchupProof{}, false
}

// ConsumerPartitionSourceGeneration checks the sealed local witness without
// waiting on a disk scan or accepting a stale source incarnation.
func (f *BrokerFSM) consumerPartitionSourceGeneration(request BootstrapBeginRequest) (disk.ContentGeneration, bool) {
	if !f.consumerPartitionWitnessMu.TryRLock() {
		return disk.ContentGeneration{}, false
	}
	defer f.consumerPartitionWitnessMu.RUnlock()
	f.mu.RLock()
	proof, ok := f.consumerPartitionSourceWitnessLocked(request)
	f.mu.RUnlock()
	local := f.consumerPartitionWitnesses[request.Partition]
	if !ok || local == nil || local.revoked || local.pin == nil || local.proof.ConsumerHistory.LocalWitnessID != proof.ConsumerHistory.LocalWitnessID ||
		emptyISRProofIdentity(local.proof) != emptyISRProofIdentity(proof) ||
		!local.input.partition.TryCheckConsumerHistoryVisibility(local.input.visibility, local.input.end, false) {
		return disk.ContentGeneration{}, false
	}
	return local.input.generation, true
}
