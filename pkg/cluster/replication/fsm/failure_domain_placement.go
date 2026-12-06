package fsm

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/cursus-io/cursus/pkg/config"
)

type FailureDomainPlacementActivation struct {
	Servers []string `json:"servers"`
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
		if !cooperativeCapable(broker, FailureDomainPlacementProtocolVersion) ||
			broker.FailureDomain == "" || config.ValidateBrokerFailureDomain(broker.FailureDomain) != nil {
			return fmt.Errorf("broker %s has incomplete failure domain placement capability", id)
		}
	}
	return nil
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
	if err := validateFailureDomainPlacementBrokers(f.brokers); err != nil {
		return err
	}
	seen := make(map[string]bool, len(command.Servers))
	for _, id := range command.Servers {
		if seen[id] || f.brokers[id] == nil {
			return fmt.Errorf("failure domain placement has invalid Raft server %s", id)
		}
		seen[id] = true
	}
	f.failureDomainPlacementActivated = true
	return nil
}

// spreadReplicaDomains prefers the least represented domain, breaking ties
// with the existing partition-specific hash order.
func spreadReplicaDomains(order []string, brokers map[string]*BrokerInfo, leader string, count int) []string {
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
		appendReplica(best)
	}
	return replicas
}
