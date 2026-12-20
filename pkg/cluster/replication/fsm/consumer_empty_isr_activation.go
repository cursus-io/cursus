package fsm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/metrics"
)

var errConsumerEmptyISRConflict = errors.New("consumer empty ISR recovery held by conflicting certified witnesses")

// ConsumerEmptyISRConflictError carries the two independently validated proof
// envelopes which justify recording a conflict in the replicated FSM.
type ConsumerEmptyISRConflictError struct {
	First  ISRCatchupProof `json:"first"`
	Second ISRCatchupProof `json:"second"`
}

func (e *ConsumerEmptyISRConflictError) Error() string {
	return consumerEmptyISRConflictReason(e.First, e.Second)
}

func consumerEmptyISRConflictReason(a, b ISRCatchupProof) string {
	if a.ConsumerHistory == nil || b.ConsumerHistory == nil || a.RetainedPrefix == nil || b.RetainedPrefix == nil ||
		a.Topic != b.Topic || a.ConsumerHistory.PartitionOnly != b.ConsumerHistory.PartitionOnly || a.ConsumerReadmission != b.ConsumerReadmission || a.ConsumerHistory.AuthorityDigest != b.ConsumerHistory.AuthorityDigest {
		return ""
	}
	if a.ConsumerHistory.PartitionOnly && a.Partition != b.Partition {
		return ""
	}
	if a.Partition == b.Partition && a.BrokerID == b.BrokerID && emptyISRProofIdentity(a) != emptyISRProofIdentity(b) {
		return "conflicting consumer empty ISR witnesses from one broker"
	}
	if a.ConsumerHistory.HistoryVectorDigest == b.ConsumerHistory.HistoryVectorDigest &&
		(a.ConsumerHistory.ReplayDigest != b.ConsumerHistory.ReplayDigest || a.Partition == b.Partition && a.RetainedPrefix.HistoryDigest != b.RetainedPrefix.HistoryDigest) {
		return "consumer empty ISR original history has conflicting replay results"
	}
	return ""
}

func (f *BrokerFSM) applyConsumerEmptyISRConflict(data string) interface{} {
	var conflict ConsumerEmptyISRConflictError
	if err := decodeStrictJSON([]byte(data), &conflict); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if consumerEmptyISRConflictReason(conflict.First, conflict.Second) == "" {
		return fmt.Errorf("consumer empty ISR conflict lacks contradictory witnesses")
	}
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	if err != nil || authority != conflict.First.ConsumerHistory.AuthorityDigest {
		return fmt.Errorf("consumer empty ISR conflict authority changed")
	}
	if f.consumerEmptyISRConflictAuthority == authority {
		return nil
	}
	validate := func(p ISRCatchupProof) error {
		if p.ConsumerHistory.PartitionOnly {
			return f.validateConsumerPartitionWitnessLocked(p)
		}
		return f.validateCertifiedISRRecoveryWitnessLocked(p, p.ConsumerReadmission)
	}
	if err := validate(conflict.First); err != nil {
		return err
	}
	if err := validate(conflict.Second); err != nil {
		return err
	}
	f.consumerEmptyISRConflictAuthority = authority
	return nil
}

func consumerEmptyISRCapable(b *BrokerInfo) bool {
	return b != nil && b.RecoveryProtocol >= ConsumerEmptyISRRecoveryProtocolVersion &&
		b.IncarnationID != "" && b.IncarnationEpoch != 0
}

func validateConsumerEmptyISRCapabilities(brokers map[string]*BrokerInfo) error {
	if len(brokers) == 0 {
		return fmt.Errorf("consumer empty ISR activation requires registered brokers")
	}
	for id, b := range brokers {
		if (b == nil || b.Status != "inactive") && !consumerEmptyISRCapable(b) {
			return fmt.Errorf("consumer empty ISR recovery capability unavailable on broker %s", id)
		}
	}
	return nil
}

// ConsumerEmptyISRActivationCoverage requires authoritative offsets partition metadata.
func (f *BrokerFSM) ConsumerEmptyISRActivationCoverage() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.consumerEmptyISRActivationCoverageLocked()
}

func (f *BrokerFSM) consumerEmptyISRActivationCoverageLocked() bool {
	definition := f.topicState[config.ConsumerOffsetsTopicName]
	if definition == nil || definition.Partitions == 0 {
		return false
	}
	first := f.partitionMetadata[fmt.Sprintf("%s-0", definition.Name)]
	if first == nil || !first.CommittedHWMKnown || first.LocalCommit || len(first.Replicas) == 0 {
		return false
	}
	for partition := 1; partition < definition.Partitions; partition++ {
		meta := f.partitionMetadata[fmt.Sprintf("%s-%d", definition.Name, partition)]
		if meta == nil || !meta.CommittedHWMKnown || meta.LocalCommit || len(meta.Replicas) == 0 {
			return false
		}
	}
	return true
}

func (f *BrokerFSM) ConsumerEmptyISRActivationNeeded() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.consumerEmptyISRActivated || !f.consumerHistoryActivated || !f.consumerEmptyISRActivationCoverageLocked() {
		return false
	}
	for p := 0; p < f.topicState[consumerOffsets].Partitions; p++ {
		if meta := f.partitionMetadata[fmt.Sprintf("%s-%d", consumerOffsets, p)]; meta != nil && len(meta.ISR) == 0 {
			return true
		}
	}
	return false
}

func (f *BrokerFSM) ConsumerEmptyISREnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.consumerEmptyISRActivated
}

// ConsumerEmptyISRActivation carries the process attestations needed to
// determine one recovery minimum on every voter, including voters restored
// from a pre-activation snapshot which omitted the new registration field.
type ConsumerEmptyISRActivation struct {
	Voters        []string                                `json:"voters"`
	Registrations map[string]ConsumerRecoveryRegistration `json:"registrations"`
}

type ConsumerRecoveryRegistration struct {
	IncarnationID    string    `json:"incarnation_id"`
	IncarnationEpoch uint64    `json:"incarnation_epoch"`
	DefaultMinISR    int       `json:"default_min_isr"`
	RegistrationTime time.Time `json:"registration_time"`
}

// BuildConsumerEmptyISRActivation is called by the Raft leader under its
// membership gate, after reading the current voter configuration.
func (f *BrokerFSM) BuildConsumerEmptyISRActivation(voters []string) (ConsumerEmptyISRActivation, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	command := ConsumerEmptyISRActivation{Voters: slices.Clone(voters), Registrations: make(map[string]ConsumerRecoveryRegistration)}
	for id, broker := range f.brokers {
		if broker != nil && broker.Status == "inactive" && !slices.Contains(voters, id) {
			continue
		}
		if !consumerEmptyISRCapable(broker) || broker.ConsumerRecoveryDefaultMinISR < 1 {
			return ConsumerEmptyISRActivation{}, fmt.Errorf("consumer empty ISR recovery minimum unavailable on broker %s", id)
		}
		command.Registrations[id] = ConsumerRecoveryRegistration{IncarnationID: broker.IncarnationID, IncarnationEpoch: broker.IncarnationEpoch, DefaultMinISR: broker.ConsumerRecoveryDefaultMinISR, RegistrationTime: broker.LastSeen}
	}
	for _, id := range voters {
		if _, ok := command.Registrations[id]; !ok {
			return ConsumerEmptyISRActivation{}, fmt.Errorf("consumer empty ISR recovery registration unavailable on voter %s", id)
		}
	}
	return command, nil
}

func (f *BrokerFSM) applyConsumerEmptyISRActivation(data string) interface{} {
	var command ConsumerEmptyISRActivation
	if err := decodeStrictJSON([]byte(data), &command); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.consumerEmptyISRActivated {
		return nil
	}
	if !f.consumerHistoryActivated || len(command.Voters) == 0 {
		return fmt.Errorf("consumer empty ISR recovery requires activated consumer history and registered Raft members")
	}
	definition := f.topicState[config.ConsumerOffsetsTopicName]
	if definition == nil || !config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
		return fmt.Errorf("consumer empty ISR activation requires the compacted offsets topic")
	}
	empty := false
	for partition := range definition.Partitions {
		meta := f.partitionMetadata[fmt.Sprintf("%s-%d", definition.Name, partition)]
		if meta != nil && meta.CommittedHWMKnown && len(meta.ISR) == 0 {
			empty = true
			break
		}
	}
	if !empty {
		return fmt.Errorf("consumer empty ISR activation requires an empty offsets ISR with known HWM")
	}
	if !f.consumerEmptyISRActivationCoverageLocked() {
		return fmt.Errorf("consumer empty ISR activation requires known committed replica assignments")
	}
	if err := validateConsumerEmptyISRCapabilities(f.brokers); err != nil {
		return err
	}
	seen := make(map[string]bool, len(command.Voters))
	for _, id := range command.Voters {
		if seen[id] || !consumerEmptyISRCapable(f.brokers[id]) {
			return fmt.Errorf("invalid consumer empty ISR recovery Raft member %s", id)
		}
		seen[id] = true
	}
	minimum := 0
	for id, broker := range f.brokers {
		if broker != nil && broker.Status == "inactive" && !seen[id] {
			continue
		}
		report, ok := command.Registrations[id]
		if !ok || broker == nil || report.IncarnationID != broker.IncarnationID ||
			report.IncarnationEpoch != broker.IncarnationEpoch || !report.RegistrationTime.Equal(broker.LastSeen) || report.DefaultMinISR < 1 {
			return fmt.Errorf("stale or missing consumer recovery minimum for broker %s", id)
		}
		minimum = max(minimum, report.DefaultMinISR)
	}
	if minimum < 1 {
		return fmt.Errorf("consumer recovery minimum unavailable")
	}
	for id, report := range command.Registrations {
		if broker := f.brokers[id]; broker != nil && report.IncarnationID == broker.IncarnationID && report.IncarnationEpoch == broker.IncarnationEpoch && report.RegistrationTime.Equal(broker.LastSeen) {
			broker.ConsumerRecoveryDefaultMinISR = report.DefaultMinISR
		}
	}
	f.consumerEmptyISRMinISR = minimum
	f.consumerEmptyISRActivated = true
	metrics.ConsumerEmptyISRActivated.Set(1)
	return nil
}

// The revision is a replicated fence for changes which can affect strict replay
// without advancing an offsets partition HWM. Include rejected commands as
// well because local materialization results must not change this Raft fence.
func changesConsumerEmptyISRAuthority(data string) bool {
	for _, prefix := range []string{
		"CONSUMER_EMPTY_ISR_ACTIVATE:", "GROUP_SYNC:", "OFFSET_SYNC:", "BATCH_OFFSET:",
		"TXN_SYNC:", "TOPIC_DELETE:", "TOPIC_TRUNCATE:", "TOPIC_CONFIG:", "TOPIC:",
		"CONSUMER_ROUTING_ACTIVATE:", "COOPERATIVE_CONSUMER_ACTIVATE:",
		"COOPERATIVE_PARTITION_GROWTH_ACTIVATE:", "CONSUMER_TRANSACTION_HISTORY_ACTIVATE:",
	} {
		if strings.HasPrefix(data, prefix) {
			return true
		}
	}
	return false
}
