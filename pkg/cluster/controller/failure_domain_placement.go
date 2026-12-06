package controller

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
)

// ActivateFailureDomainPlacement waits for every Raft member to advertise support.
// REGISTER rechecks the same capability once activation is committed.
func ActivateFailureDomainPlacement(rm RaftManager) error {
	if rm == nil || rm.GetFSM() == nil || !rm.IsLeader() {
		return nil
	}
	state := rm.GetFSM()
	if state.FailureDomainPlacementEnabled() {
		return nil
	}
	brokers := state.GetBrokers()
	capable := make(map[string]bool, len(brokers))
	for _, broker := range brokers {
		if broker.LifecycleProtocol < fsm.FailureDomainPlacementProtocolVersion ||
			broker.RecoveryProtocol < fsm.BootstrapRecoveryProtocolVersion ||
			broker.IncarnationID == "" || broker.IncarnationEpoch == 0 || broker.FailureDomain == "" {
			return nil
		}
		capable[broker.ID] = true
	}
	configuration := rm.GetConfiguration()
	if configuration == nil {
		return fmt.Errorf("Raft configuration unavailable")
	}
	if err := configuration.Error(); err != nil {
		return err
	}
	var command fsm.FailureDomainPlacementActivation
	for _, server := range configuration.Configuration().Servers {
		id := string(server.ID)
		if !capable[id] {
			return nil
		}
		command.Servers = append(command.Servers, id)
	}
	if len(command.Servers) == 0 {
		return nil
	}
	sort.Strings(command.Servers)
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	return rm.ApplyCommand("FAILURE_DOMAIN_PLACEMENT_ACTIVATE", data)
}
