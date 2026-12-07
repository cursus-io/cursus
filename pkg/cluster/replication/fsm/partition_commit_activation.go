package fsm

import (
	"fmt"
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

func (f *BrokerFSM) applyPartitionLocalCommitActivation(data string) interface{} {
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
		meta.Leader != cmd.Leader || PartitionCommitGeneration(meta) != cmd.Generation ||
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
	for _, broker := range f.brokers {
		if broker != nil && (!broker.PartitionLocalCommit || !broker.PartitionLocalReadmission) {
			return fmt.Errorf("broker %s does not support partition-local commits", broker.ID)
		}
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
