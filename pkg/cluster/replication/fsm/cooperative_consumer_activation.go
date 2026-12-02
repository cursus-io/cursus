package fsm

import (
	"encoding/json"
	"fmt"
)

type CooperativeConsumerActivation struct {
	Voters []string `json:"voters"`
}

func (f *BrokerFSM) CooperativeConsumerEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.cooperativeConsumerActivated
}

func (f *BrokerFSM) CooperativePartitionGrowthEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.cooperativePartitionGrowthActivated
}

func cooperativeCapable(broker *BrokerInfo, version int) bool {
	return broker != nil && broker.IncarnationID != "" && broker.IncarnationEpoch > 0 &&
		broker.RecoveryProtocol >= BootstrapRecoveryProtocolVersion && broker.LifecycleProtocol >= version
}

func validateCooperativeConsumerBrokers(brokers map[string]*BrokerInfo) error {
	return validateCooperativeBrokers(brokers, CooperativeConsumerProtocolVersion)
}

func validateCooperativeBrokers(brokers map[string]*BrokerInfo, version int) error {
	if len(brokers) == 0 {
		return fmt.Errorf("cooperative consumer activation requires registered brokers")
	}
	for id, broker := range brokers {
		if !cooperativeCapable(broker, version) {
			return fmt.Errorf("cooperative consumer activation requires complete recovery capability on broker %s", id)
		}
	}
	return nil
}

func (f *BrokerFSM) applyCooperativeConsumerActivation(data string) interface{} {
	var command CooperativeConsumerActivation
	if err := json.Unmarshal([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cooperativeConsumerActivated {
		return nil
	}
	if len(command.Voters) == 0 {
		return fmt.Errorf("cooperative consumer activation requires current voters")
	}
	if err := validateCooperativeConsumerBrokers(f.brokers); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(command.Voters))
	for _, id := range command.Voters {
		if _, duplicate := seen[id]; duplicate || !cooperativeCapable(f.brokers[id], CooperativeConsumerProtocolVersion) {
			return fmt.Errorf("cooperative consumer activation has invalid voter %s", id)
		}
		seen[id] = struct{}{}
	}
	f.cooperativeConsumerActivated = true
	return nil
}

func (f *BrokerFSM) applyCooperativePartitionGrowthActivation(data string) interface{} {
	var command CooperativeConsumerActivation
	if err := json.Unmarshal([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.cooperativePartitionGrowthActivated {
		return nil
	}
	if !f.cooperativeConsumerActivated || len(command.Voters) == 0 {
		return fmt.Errorf("cooperative partition growth requires cooperative consumers and current voters")
	}
	if err := validateCooperativeBrokers(f.brokers, CooperativePartitionGrowthProtocolVersion); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(command.Voters))
	for _, id := range command.Voters {
		if _, duplicate := seen[id]; duplicate || !cooperativeCapable(f.brokers[id], CooperativePartitionGrowthProtocolVersion) {
			return fmt.Errorf("cooperative partition growth activation has invalid voter %s", id)
		}
		seen[id] = struct{}{}
	}
	f.cooperativePartitionGrowthActivated = true
	return nil
}
