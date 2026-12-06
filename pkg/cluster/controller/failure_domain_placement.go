package controller

import (
	"encoding/json"
	"errors"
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
	configuration := rm.GetConfiguration()
	if configuration == nil {
		return errors.New("cluster configuration unavailable")
	}
	if err := configuration.Error(); err != nil {
		return err
	}
	members := make(map[string]bool)
	var command fsm.FailureDomainPlacementActivation
	for _, server := range configuration.Configuration().Servers {
		id := string(server.ID)
		members[id] = true
		command.Servers = append(command.Servers, id)
	}
	if len(command.Servers) == 0 {
		return nil
	}
	for _, broker := range brokers {
		if !members[broker.ID] && broker.Status != "active" {
			continue
		}
		if broker.LifecycleProtocol < fsm.FailureDomainPlacementProtocolVersion ||
			broker.RecoveryProtocol < fsm.BootstrapRecoveryProtocolVersion ||
			broker.IncarnationID == "" || broker.IncarnationEpoch == 0 || broker.FailureDomain == "" {
			return nil
		}
		delete(members, broker.ID)
		command.Brokers = append(command.Brokers, fsm.FailureDomainBroker{
			ID: broker.ID, Domain: broker.FailureDomain, IncarnationID: broker.IncarnationID,
			IncarnationEpoch: broker.IncarnationEpoch,
		})
	}
	if len(members) != 0 {
		return nil
	}
	sort.Strings(command.Servers)
	sort.Slice(command.Brokers, func(i, j int) bool { return command.Brokers[i].ID < command.Brokers[j].ID })
	data, err := json.Marshal(command)
	if err != nil {
		return err
	}
	return rm.ApplyCommand("FAILURE_DOMAIN_PLACEMENT_ACTIVATE", data)
}
