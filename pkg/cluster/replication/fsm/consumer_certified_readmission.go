package fsm

import (
	"fmt"
	"strconv"

	"github.com/cursus-io/cursus/pkg/metrics"
)

// ConsumerCertifiedReadmission pairs a current leader witness with a fully
// caught-up receiver. Original history continuity alone cannot prove that the
// receiver retained every record necessary for consumer replay.
type ConsumerCertifiedReadmission struct {
	Source   ISRCatchupProof `json:"source"`
	Receiver ISRCatchupProof `json:"receiver"`
}

func (f *BrokerFSM) BuildConsumerCertifiedReadmission(proofs []ISRCatchupProof) (ConsumerCertifiedReadmission, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	pairs, err := f.buildConsumerCertifiedReadmissionsLocked(proofs)
	if err != nil || len(pairs) == 0 {
		return ConsumerCertifiedReadmission{}, false, err
	}
	return pairs[0], true, nil
}

func (f *BrokerFSM) buildConsumerCertifiedReadmissionsLocked(proofs []ISRCatchupProof) ([]ConsumerCertifiedReadmission, error) {
	if len(proofs) == 0 || f.consumerDistributedHasEmptyISRLocked() {
		return nil, nil
	}
	first := proofs[0]
	key := first.Topic + "-" + strconv.Itoa(first.Partition)
	meta := f.partitionMetadata[key]
	if meta == nil || len(meta.ISR) == 0 || len(meta.ISR) == len(meta.Replicas) {
		return nil, nil
	}
	byBroker := make(map[string]ISRCatchupProof, len(proofs))
	for _, proof := range proofs {
		if proof.Topic != first.Topic || proof.Partition != first.Partition || f.validateCertifiedISRRecoveryWitnessLocked(proof, true) != nil {
			continue
		}
		if old, ok := byBroker[proof.BrokerID]; ok && consumerEmptyISRConflictReason(old, proof) != "" {
			return nil, &ConsumerEmptyISRConflictError{First: old, Second: proof}
		}
		byBroker[proof.BrokerID] = proof
	}
	source, ok := byBroker[meta.Leader]
	if !ok {
		return nil, nil
	}
	var selected []ConsumerCertifiedReadmission
	for _, broker := range meta.Replicas {
		if containsString(meta.ISR, broker) {
			continue
		}
		receiver, exists := byBroker[broker]
		if !exists {
			continue
		}
		if consumerEmptyISRConflictReason(source, receiver) != "" {
			return nil, &ConsumerEmptyISRConflictError{First: source, Second: receiver}
		}
		if emptyISRProofIdentity(source) != emptyISRProofIdentity(receiver) {
			metrics.EmptyISRProofAttempts.WithLabelValues("readmission_history_mismatch").Inc()
			continue
		}
		selected = append(selected, ConsumerCertifiedReadmission{Source: source, Receiver: receiver})
	}
	return selected, nil
}

func (f *BrokerFSM) applyConsumerCertifiedReadmission(data string) interface{} {
	var command ConsumerCertifiedReadmission
	if err := decodeStrictJSON([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	meta, err := f.validateConsumerCertifiedReadmissionLocked(command)
	if err != nil || meta == nil {
		return err
	}
	return addISRCatchupMemberLocked(meta, command.Receiver.BrokerID, command.Receiver.Topic+"-"+strconv.Itoa(command.Receiver.Partition))
}

func (f *BrokerFSM) validateConsumerCertifiedReadmissionLocked(command ConsumerCertifiedReadmission) (*PartitionMetadata, error) {
	a, b := command.Source, command.Receiver
	if a.Topic != b.Topic || a.Partition != b.Partition || a.BrokerID == b.BrokerID || !a.ConsumerReadmission || !b.ConsumerReadmission {
		return nil, fmt.Errorf("invalid consumer certified readmission identity")
	}
	key := b.Topic + "-" + strconv.Itoa(b.Partition)
	meta := f.partitionMetadata[key]
	if meta != nil && containsString(meta.ISR, b.BrokerID) {
		return nil, nil
	}
	if f.consumerDistributedHasEmptyISRLocked() {
		return nil, fmt.Errorf("distributed empty ISR recovery pending")
	}
	if err := f.validateCertifiedISRRecoveryWitnessLocked(a, true); err != nil {
		return nil, err
	}
	if err := f.validateCertifiedISRRecoveryWitnessLocked(b, true); err != nil {
		return nil, err
	}
	if a.BrokerID != meta.Leader || !containsString(meta.ISR, a.BrokerID) || emptyISRProofIdentity(a) != emptyISRProofIdentity(b) {
		return nil, fmt.Errorf("consumer certified readmission history or source mismatch")
	}
	return meta, nil
}
