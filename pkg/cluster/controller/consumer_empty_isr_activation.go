package controller

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
)

// ActivateConsumerEmptyISRRecovery defers the irreversible format transition
// until there is an empty offsets ISR and every Raft member and registration
// can interpret the new recovery command and snapshot.
func ActivateConsumerEmptyISRRecovery(rm RaftManager) error {
	if rm == nil || rm.GetFSM() == nil || !rm.IsLeader() {
		return nil
	}
	state := rm.GetFSM()
	if state.ConsumerEmptyISREnabled() || !state.ConsumerHistoryEnabled() {
		return nil
	}
	definition, ok := state.GetTopicDefinition(config.ConsumerOffsetsTopicName)
	if !ok || !config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
		return nil
	}
	needed := false
	for p := 0; p < definition.Partitions; p++ {
		meta := state.GetPartitionMetadata(fmt.Sprintf("%s-%d", definition.Name, p))
		if meta != nil && len(meta.ISR) == 0 && meta.CommittedHWMKnown {
			needed = true
			break
		}
	}
	if !needed || !state.ConsumerEmptyISRActivationCoverage() {
		return nil
	}
	brokers := state.GetBrokers()
	capable := make(map[string]bool, len(brokers))
	for _, broker := range brokers {
		if broker.RecoveryProtocol >= fsm.ConsumerEmptyISRRecoveryProtocolVersion &&
			broker.IncarnationID != "" && broker.IncarnationEpoch != 0 && broker.ConsumerRecoveryDefaultMinISR > 0 {
			capable[broker.ID] = true
		} else if broker.Status != "inactive" {
			return nil
		}
	}
	configuration := rm.GetConfiguration()
	if configuration == nil {
		return fmt.Errorf("consumer empty ISR recovery Raft configuration unavailable")
	}
	if err := configuration.Error(); err != nil {
		return err
	}
	var voters []string
	for _, server := range configuration.Configuration().Servers {
		if !capable[string(server.ID)] {
			return nil
		}
		voters = append(voters, string(server.ID))
	}
	if len(voters) == 0 {
		return nil
	}
	sort.Strings(voters)
	command, err := state.BuildConsumerEmptyISRActivation(voters)
	if err != nil {
		return err
	}
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	return rm.ApplyCommand("CONSUMER_EMPTY_ISR_ACTIVATE", data)
}
