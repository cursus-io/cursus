package fsm

import (
	"encoding/json"
	"fmt"

	"github.com/cursus-io/cursus/pkg/config"
)

// BrokerFailureDomainReport refreshes the label of an existing incarnation.
// It cannot change membership, advertise capabilities, or reactivate a broker.
type BrokerFailureDomainReport struct {
	BrokerID      string `json:"broker_id"`
	IncarnationID string `json:"incarnation_id"`
	FailureDomain string `json:"failure_domain"`
}

func (f *BrokerFSM) applyBrokerFailureDomainReport(data string) interface{} {
	var report BrokerFailureDomainReport
	if err := json.Unmarshal([]byte(data), &report); err != nil {
		return err
	}
	if report.BrokerID == "" || report.IncarnationID == "" || report.FailureDomain == "" {
		return fmt.Errorf("broker failure domain report requires an identity, incarnation and label")
	}
	if err := config.ValidateBrokerFailureDomain(report.FailureDomain); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	broker := f.brokers[report.BrokerID]
	if broker == nil || broker.Status != "active" || broker.IncarnationID != report.IncarnationID {
		return fmt.Errorf("broker failure domain report does not match an active incarnation")
	}
	if broker.FailureDomain != "" && broker.FailureDomain != report.FailureDomain {
		return fmt.Errorf("broker failure domain report conflicts with the registered label")
	}
	broker.FailureDomain = report.FailureDomain
	return nil
}
