package fsm

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
)

type PartitionLocalCommitActivation struct {
	ReqID        string `json:"req_id,omitempty"`
	Topic        string
	Partition    int
	InstanceID   string
	Leader       string
	Generation   partitioncommit.Generation
	CommittedHWM uint64
	ISR          []partitioncommit.Replica
	Members      []PartitionCommitMember
}

type PartitionCommitMember struct {
	ID          string
	Incarnation string
	Epoch       uint64
}

// PartitionCommitActivationMembers captures current Raft members and active
// registrations awaiting admission. Inactive registered nonmembers cannot vote.
func (f *BrokerFSM) PartitionCommitActivationMembers(servers []string) ([]PartitionCommitMember, error) {
	if len(servers) == 0 {
		return nil, ErrPartitionCommitFenced
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	required := make(map[string]bool, len(servers))
	for _, id := range servers {
		required[id] = true
	}
	for id, b := range f.brokers {
		if b != nil && b.Status == "active" {
			required[id] = true
		}
	}
	members := make([]PartitionCommitMember, 0, len(required))
	for id := range required {
		b := f.brokers[id]
		if b == nil || !b.PartitionCommitEvidence || !b.PartitionLocalCommit || !b.PartitionLocalReadmission ||
			b.IncarnationID == "" || b.IncarnationEpoch == 0 {
			return nil, fmt.Errorf("broker %s does not support partition-local commits", id)
		}
		members = append(members, PartitionCommitMember{ID: id, Incarnation: b.IncarnationID, Epoch: b.IncarnationEpoch})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	return members, nil
}

// SetPartitionLocalCommitReady is called after the local downgrade fence is durable.
func (f *BrokerFSM) SetPartitionLocalCommitReady(ready bool) {
	f.partitionLocalCommitReady.Store(ready)
}

func (f *BrokerFSM) PartitionLocalCommitReady() bool {
	return f.partitionLocalCommitReady.Load()
}

func (f *BrokerFSM) HasPartitionLocalCommitAuthority() bool {
	if f == nil {
		return false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.hasPartitionLocalCommitAuthorityLocked("")
}

func (f *BrokerFSM) hasPartitionLocalCommitAuthorityLocked(name string) bool {
	for key, meta := range f.partitionMetadata {
		if meta == nil || !meta.LocalCommit {
			continue
		}
		if name == "" {
			return true
		}
		if pos := strings.LastIndexByte(key, '-'); pos >= 0 && key[:pos] == name {
			return true
		}
	}
	return false
}

func (f *BrokerFSM) applyPartitionLocalCommitActivation(data string, index uint64) interface{} {
	var cmd PartitionLocalCommitActivation
	if err := decodeStrictJSON([]byte(data), &cmd); err != nil {
		return fmt.Errorf("decode partition commit activation: %w", err)
	}
	key := fmt.Sprintf("%s-%d", cmd.Topic, cmd.Partition)
	f.mu.Lock()
	defer f.mu.Unlock()
	meta, definition := f.partitionMetadata[key], f.topicState[cmd.Topic]
	if meta == nil || definition == nil || !meta.CommittedHWMKnown ||
		definition.InstanceID == "" || definition.InstanceID != cmd.InstanceID ||
		definition.EventSourcing || strings.HasPrefix(cmd.Topic, "__") ||
		config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) ||
		meta.Leader != cmd.Leader || PartitionCommitGeneration(meta).LeaderEpoch != cmd.Generation.LeaderEpoch ||
		meta.LifecycleEpoch != cmd.Generation.LifecycleEpoch ||
		meta.CommittedHWM != cmd.CommittedHWM || len(meta.RecoveryReplicas) != 0 ||
		!containsString(meta.ISR, cmd.Leader) {
		return ErrPartitionCommitFenced
	}
	if meta.LocalCommit {
		return nil
	}
	if len(meta.ISR) == 0 || len(meta.Replicas) != definition.ReplicationFactor || !sameStringSet(meta.Replicas, meta.ISR) {
		return ErrPartitionCommitFenced
	}
	if len(cmd.Members) == 0 {
		// Replay entries written before the membership attestation existed.
		if PartitionCommitGeneration(meta) != cmd.Generation {
			return ErrPartitionCommitFenced
		}
		for _, b := range f.brokers {
			if b != nil && (!b.PartitionLocalCommit || !b.PartitionLocalReadmission) {
				return ErrPartitionCommitFenced
			}
		}
	} else {
		if index == 0 || len(cmd.ISR) != len(meta.ISR) {
			return ErrPartitionCommitFenced
		}
		members := make(map[string]bool, len(cmd.Members))
		for _, entry := range cmd.Members {
			b := f.brokers[entry.ID]
			if members[entry.ID] || b == nil || entry.Incarnation == "" || entry.Epoch == 0 ||
				b.IncarnationID != entry.Incarnation || b.IncarnationEpoch != entry.Epoch {
				return ErrPartitionCommitFenced
			}
			members[entry.ID] = true
		}
		for id, b := range f.brokers {
			if b != nil && b.Status == "active" && !members[id] {
				return ErrPartitionCommitFenced
			}
		}
		var isr []string
		for _, voter := range cmd.ISR {
			b := f.brokers[voter.ID]
			if !members[voter.ID] || b.Status != "active" || b.IncarnationID != voter.Incarnation {
				return ErrPartitionCommitFenced
			}
			isr = append(isr, voter.ID)
		}
		if !sameStringSet(isr, meta.ISR) {
			return ErrPartitionCommitFenced
		}
		// Replay restores the capability of the exact attested processes.
		for id := range members {
			b := f.brokers[id]
			b.PartitionCommitEvidence = true
			b.PartitionLocalCommit = true
			b.PartitionLocalReadmission = true
		}
		meta.ISRRevision = index
	}
	meta.LocalCommit = true
	return nil
}

// projectPartitionCommitHWM exposes the local durable witness to the data
// plane. The serialized Raft metadata retains its original activation floor.
func (f *BrokerFSM) projectPartitionCommitHWM(key string, meta *PartitionMetadata) {
	if containsString(meta.ISR, f.partitionCommitBroker) {
		meta.CommittedHWMKnown = false
	}
	// A broker removed from the ISR still needs its own verified floor to
	// reopen the old disk without truncating data that was acknowledged.
	separator := strings.LastIndexByte(key, '-')
	if separator <= 0 {
		return
	}
	partition, err := strconv.Atoi(key[separator+1:])
	if err != nil {
		return
	}
	definition, ok := f.GetTopicDefinition(key[:separator])
	if !ok || definition.InstanceID == "" || definition.LifecycleEpoch != meta.LifecycleEpoch {
		return
	}
	evidence, err := f.ReadLocalCommitEvidence(partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: partition})
	generation := PartitionCommitGeneration(meta)
	if err != nil || evidence.Generation.LifecycleEpoch != generation.LifecycleEpoch ||
		evidence.Generation.LeaderEpoch > generation.LeaderEpoch ||
		evidence.Generation.ISRRevision > generation.ISRRevision ||
		evidence.Boundary.End < meta.CommittedHWM {
		return
	}
	meta.CommittedHWMKnown = true
	meta.CommittedHWM = evidence.Boundary.End
}
