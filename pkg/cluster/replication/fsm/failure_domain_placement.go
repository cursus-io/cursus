package fsm

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/cursus-io/cursus/pkg/config"
)

type FailureDomainPlacementActivation struct {
	Servers []string              `json:"servers"`
	Brokers []FailureDomainBroker `json:"brokers"`
}

type FailureDomainBroker struct {
	ID               string `json:"id"`
	Domain           string `json:"domain"`
	IncarnationID    string `json:"incarnation_id"`
	IncarnationEpoch uint64 `json:"incarnation_epoch"`
}

func (f *BrokerFSM) FailureDomainPlacementEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.failureDomainPlacementActivated
}

func validateFailureDomainPlacementBrokers(brokers map[string]*BrokerInfo) error {
	if len(brokers) == 0 {
		return fmt.Errorf("failure domain placement requires registered brokers")
	}
	ids := make([]string, 0, len(brokers))
	for id := range brokers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		broker := brokers[id]
		if broker == nil {
			return fmt.Errorf("missing broker %s", id)
		}
		if broker.Status != "active" && broker.FailureDomain == "" {
			continue
		}
		if !cooperativeCapable(broker, FailureDomainPlacementProtocolVersion) || !validPlacementDomain(broker.FailureDomain) {
			return fmt.Errorf("broker %s has incomplete failure domain placement capability", id)
		}
	}
	return nil
}

func validPlacementDomain(domain string) bool {
	return domain != "" && config.ValidateBrokerFailureDomain(domain) == nil
}

func (f *BrokerFSM) applyFailureDomainPlacementActivation(data string) interface{} {
	var command FailureDomainPlacementActivation
	if err := json.Unmarshal([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failureDomainPlacementActivated {
		return nil
	}
	if len(command.Servers) == 0 {
		return fmt.Errorf("failure domain placement requires current Raft servers")
	}
	seen := make(map[string]bool, len(command.Servers))
	for _, id := range command.Servers {
		if seen[id] || f.brokers[id] == nil {
			return fmt.Errorf("failure domain placement has invalid Raft server %s", id)
		}
		seen[id] = true
	}
	// Legacy snapshots omit domains. The activation record supplies labels
	// for specific process incarnations so the same log replays after restore.
	domains := make(map[string]string, len(command.Brokers))
	for _, entry := range command.Brokers {
		broker := f.brokers[entry.ID]
		if !cooperativeCapable(broker, FailureDomainPlacementProtocolVersion) ||
			broker.IncarnationID != entry.IncarnationID || broker.IncarnationEpoch != entry.IncarnationEpoch ||
			!validPlacementDomain(entry.Domain) || domains[entry.ID] != "" {
			return fmt.Errorf("invalid failure domain activation record for broker %s", entry.ID)
		}
		domains[entry.ID] = entry.Domain
	}
	ids := make([]string, 0, len(f.brokers))
	for id := range f.brokers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		broker := f.brokers[id]
		if broker == nil {
			return fmt.Errorf("missing broker %s", id)
		}
		required := seen[id] || broker.Status == "active"
		if required != (domains[id] != "") {
			return fmt.Errorf("failure domain activation does not match participating broker %s", id)
		}
	}
	for _, id := range ids {
		f.brokers[id].FailureDomain = domains[id]
	}
	f.failureDomainPlacementActivated = true
	return nil
}

// spreadReplicaDomains prefers the least represented domain, breaking ties
// with the existing partition-specific hash order.
func spreadReplicaDomains(order []string, brokers map[string]*BrokerInfo, leader string, count int) ([]string, error) {
	replicas := make([]string, 0, count)
	picked := make(map[string]bool, count)
	domainCounts := make(map[string]int, count)
	appendReplica := func(id string) {
		replicas = append(replicas, id)
		picked[id] = true
		domainCounts[brokers[id].FailureDomain]++
	}
	if leader != "" {
		appendReplica(leader)
	}
	for len(replicas) < count {
		best := ""
		for _, id := range order {
			if picked[id] {
				continue
			}
			domainCount := domainCounts[brokers[id].FailureDomain]
			if best == "" || domainCount < domainCounts[brokers[best].FailureDomain] {
				best = id
				if domainCount == 0 {
					break
				}
			}
		}
		if best == "" {
			return nil, fmt.Errorf("replication factor %d exceeds available placement candidates %d", count, len(replicas))
		}
		appendReplica(best)
	}
	return replicas, nil
}
