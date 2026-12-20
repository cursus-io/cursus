package fsm

import (
	"fmt"
	"strconv"
)

// ConsumerDistributedRecoveryCommand restores all empty consumer partitions
// at one authority cut. Every partition's independently counted replay quorum
// must agree on the complete strict replay. No cut can be partially applied.
type ConsumerDistributedRecoveryCommand struct {
	Partitions []ISREmptyRecoveryCommand `json:"partitions"`
}

func (f *BrokerFSM) ConsumerDistributedHasEmptyISR() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.consumerDistributedHasEmptyISRLocked()
}

func (f *BrokerFSM) consumerDistributedHasEmptyISRLocked() bool {
	if !f.consumerDistributedRecoveryLocked() {
		return false
	}
	def := f.topicState[consumerOffsets]
	for p := 0; p < def.Partitions; p++ {
		if m := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(p)]; m != nil && len(m.ISR) == 0 {
			return true
		}
	}
	return false
}

func (f *BrokerFSM) BuildConsumerDistributedRecovery(proofs []ISRCatchupProof) (ConsumerDistributedRecoveryCommand, bool, error) {
	f.mu.RLock()
	if !f.consumerDistributedHasEmptyISRLocked() {
		f.mu.RUnlock()
		return ConsumerDistributedRecoveryCommand{}, false, nil
	}
	_, metadata, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil {
		f.mu.RUnlock()
		return ConsumerDistributedRecoveryCommand{}, false, err
	}
	byPartition := make([][]ISRCatchupProof, len(metadata))
	var first *ISRCatchupProof
	for _, proof := range proofs {
		if proof.ConsumerHistory == nil || proof.ConsumerHistory.PartitionOnly || f.validateEmptyISRRecoveryProofLocked(proof) != nil {
			continue
		}
		if first != nil && consumerEmptyISRConflictReason(*first, proof) != "" {
			f.mu.RUnlock()
			return ConsumerDistributedRecoveryCommand{}, false, &ConsumerEmptyISRConflictError{First: *first, Second: proof}
		}
		if first == nil {
			copy := proof
			first = &copy
		}
		byPartition[proof.Partition] = append(byPartition[proof.Partition], proof)
	}
	f.mu.RUnlock()
	var command ConsumerDistributedRecoveryCommand
	for p, meta := range metadata {
		if len(meta.ISR) != 0 {
			continue
		}
		if len(byPartition[p]) == 0 {
			return ConsumerDistributedRecoveryCommand{}, false, nil
		}
		part, ready, err := f.BuildISREmptyRecoveryCommand(byPartition[p])
		if err != nil || !ready {
			return ConsumerDistributedRecoveryCommand{}, false, err
		}
		command.Partitions = append(command.Partitions, part)
	}
	return command, len(command.Partitions) != 0, nil
}

func (f *BrokerFSM) applyConsumerDistributedRecovery(data string) interface{} {
	var command ConsumerDistributedRecoveryCommand
	if err := decodeStrictJSON([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applyConsumerDistributedRecoveryLocked(command)
}

func (f *BrokerFSM) applyConsumerDistributedRecoveryLocked(command ConsumerDistributedRecoveryCommand) error {
	if !f.consumerDistributedRecoveryLocked() || len(command.Partitions) == 0 {
		return fmt.Errorf("invalid distributed consumer ISR recovery")
	}
	seen := make(map[int]bool)
	var first *ConsumerEmptyISRProof
	pending := 0
	for _, part := range command.Partitions {
		if part.Topic != consumerOffsets || seen[part.Partition] || len(part.Proofs) == 0 {
			return fmt.Errorf("invalid distributed consumer partition")
		}
		seen[part.Partition] = true
		meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(part.Partition)]
		if meta == nil {
			return fmt.Errorf("missing distributed consumer partition")
		}
		if len(meta.ISR) == 0 {
			pending++
		}
		for _, proof := range part.Proofs {
			if proof.ConsumerHistory == nil || proof.ConsumerHistory.PartitionOnly {
				return fmt.Errorf("distributed recovery requires full replay witnesses")
			}
			history := proof.ConsumerHistory
			if first == nil {
				first = history
			}
			if history.AuthorityDigest != first.AuthorityDigest || history.HistoryVectorDigest != first.HistoryVectorDigest || history.ReplayDigest != first.ReplayDigest {
				return fmt.Errorf("distributed consumer replay mismatch")
			}
		}
		if err := f.validateAndApplyISREmptyRecoveryLocked(part, true); err != nil {
			return err
		}
	}
	// Exact replay of the already applied batch is a no-op.
	if pending == 0 {
		return nil
	}
	if pending != len(command.Partitions) {
		return fmt.Errorf("distributed consumer recovery cannot partially apply")
	}
	for p := 0; p < f.topicState[consumerOffsets].Partitions; p++ {
		meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(p)]
		if meta == nil || len(meta.ISR) == 0 && !seen[p] {
			return fmt.Errorf("distributed consumer recovery lacks an empty partition quorum")
		}
	}
	// The complete batch was validated against the unchanged metadata above.
	for _, part := range command.Partitions {
		meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(part.Partition)]
		selected := make([]string, len(part.Proofs))
		for i, proof := range part.Proofs {
			selected[i] = proof.BrokerID
		}
		meta.setISR(selected)
		meta.Leader = selected[0]
		meta.LeaderEpoch++
		for _, id := range selected {
			meta.RecoveryReplicas = removeString(meta.RecoveryReplicas, id)
		}
	}
	return nil
}
