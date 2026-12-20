package fsm

import (
	"fmt"
	"strconv"
)

// ConsumerDistributedReadmissionCommand admits all matching receivers observed
// at one authority cut. Validating the full batch before changing ISR revisions
// avoids repeatedly staging the same global metadata history for each receiver.
type ConsumerDistributedReadmissionCommand struct {
	Readmissions []ConsumerCertifiedReadmission `json:"readmissions"`
}

func (f *BrokerFSM) BuildConsumerDistributedReadmissions(proofs []ISRCatchupProof) (ConsumerDistributedReadmissionCommand, bool, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.consumerDistributedRecoveryLocked() || f.consumerDistributedHasEmptyISRLocked() {
		return ConsumerDistributedReadmissionCommand{}, false, nil
	}
	def := f.topicState[consumerOffsets]
	byPartition := make([][]ISRCatchupProof, def.Partitions)
	var first *ISRCatchupProof
	for _, proof := range proofs {
		if f.validateCertifiedISRRecoveryWitnessLocked(proof, true) != nil {
			continue
		}
		if first != nil && consumerEmptyISRConflictReason(*first, proof) != "" {
			return ConsumerDistributedReadmissionCommand{}, false, &ConsumerEmptyISRConflictError{First: *first, Second: proof}
		}
		if first == nil {
			copy := proof
			first = &copy
		}
		byPartition[proof.Partition] = append(byPartition[proof.Partition], proof)
	}
	var command ConsumerDistributedReadmissionCommand
	for _, partition := range byPartition {
		pairs, err := f.buildConsumerCertifiedReadmissionsLocked(partition)
		if err != nil {
			return ConsumerDistributedReadmissionCommand{}, false, err
		}
		command.Readmissions = append(command.Readmissions, pairs...)
	}
	return command, len(command.Readmissions) > 0, nil
}

func (f *BrokerFSM) applyConsumerDistributedReadmissions(data string) interface{} {
	var command ConsumerDistributedReadmissionCommand
	if err := decodeStrictJSON([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.consumerDistributedRecoveryLocked() || len(command.Readmissions) == 0 {
		return fmt.Errorf("invalid distributed consumer readmission")
	}
	type member struct {
		partition int
		broker    string
	}
	seen := make(map[member]bool)
	updates := make(map[*PartitionMetadata]PartitionMetadata)
	var first *ConsumerEmptyISRProof
	for _, pair := range command.Readmissions {
		receiver := pair.Receiver
		key := member{receiver.Partition, receiver.BrokerID}
		if seen[key] || receiver.Topic != consumerOffsets || receiver.ConsumerHistory == nil {
			return fmt.Errorf("invalid distributed consumer readmission member")
		}
		seen[key] = true
		if first == nil {
			first = receiver.ConsumerHistory
		}
		if receiver.ConsumerHistory.AuthorityDigest != first.AuthorityDigest || receiver.ConsumerHistory.HistoryVectorDigest != first.HistoryVectorDigest ||
			receiver.ConsumerHistory.ReplayDigest != first.ReplayDigest {
			return fmt.Errorf("distributed consumer readmission replay mismatch")
		}
		meta, err := f.validateConsumerCertifiedReadmissionLocked(pair)
		if err != nil {
			return err
		}
		if meta == nil {
			continue
		}
		updated, ok := updates[meta]
		if !ok {
			updated = *meta
			updated.ISR = append([]string(nil), meta.ISR...)
			updated.RecoveryReplicas = append([]string(nil), meta.RecoveryReplicas...)
		}
		if err := addISRCatchupMemberLocked(&updated, receiver.BrokerID, consumerOffsets+"-"+strconv.Itoa(receiver.Partition)); err != nil {
			return err
		}
		updates[meta] = updated
	}
	for target, updated := range updates {
		*target = updated
	}
	return nil
}
