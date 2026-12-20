package fsm

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/cursus-io/cursus/internal/faultpoint"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

var ErrPartitionCommitFenced = errors.New("partition commit fenced")

type PartitionMetadata struct {
	Leader           string   `json:"leader"`
	Replicas         []string `json:"replicas"`
	ISR              []string `json:"isr"`
	ISRRevision      uint64   `json:"isr_revision,omitempty"`
	LocalCommit      bool     `json:"local_commit,omitempty"`
	LocalISRChanged  bool     `json:"local_isr_changed,omitempty"`
	RecoveryReplicas []string `json:"recovery_replicas,omitempty"`
	LeaderEpoch      int      `json:"leader_epoch"`
	CommittedHWM     uint64   `json:"-"`
	// CommittedHWMKnown is an internal initialization invariant. Current wire
	// data always carries an explicit version and numeric committed watermark.
	CommittedHWMKnown bool   `json:"-"`
	PartitionCount    int    `json:"partition_count"`
	Idempotent        bool   `json:"idempotent"`
	LifecycleEpoch    uint64 `json:"lifecycle_epoch,omitempty"`
}

type partitionMetadataJSON struct {
	Leader              string   `json:"leader"`
	Replicas            []string `json:"replicas"`
	ISR                 []string `json:"isr"`
	ISRRevision         uint64   `json:"isr_revision,omitempty"`
	LocalCommit         bool     `json:"local_commit,omitempty"`
	LocalISRChanged     bool     `json:"local_isr_changed,omitempty"`
	RecoveryReplicas    []string `json:"recovery_replicas,omitempty"`
	LeaderEpoch         int      `json:"leader_epoch"`
	CommittedHWMVersion *int     `json:"committed_hwm_version,omitempty"`
	CommittedHWM        *uint64  `json:"committed_hwm,omitempty"`
	PartitionCount      int      `json:"partition_count"`
	Idempotent          bool     `json:"idempotent"`
	LifecycleEpoch      uint64   `json:"lifecycle_epoch,omitempty"`
}

func (m PartitionMetadata) MarshalJSON() ([]byte, error) {
	version := CommittedHWMVersionCurrent
	committed := m.CommittedHWM
	return json.Marshal(partitionMetadataJSON{
		Leader:              m.Leader,
		Replicas:            m.Replicas,
		ISR:                 m.ISR,
		ISRRevision:         m.ISRRevision,
		LocalCommit:         m.LocalCommit,
		LocalISRChanged:     m.LocalISRChanged,
		RecoveryReplicas:    m.RecoveryReplicas,
		LeaderEpoch:         m.LeaderEpoch,
		CommittedHWMVersion: &version,
		CommittedHWM:        &committed,
		PartitionCount:      m.PartitionCount,
		Idempotent:          m.Idempotent,
		LifecycleEpoch:      m.LifecycleEpoch,
	})
}

func (m *PartitionMetadata) UnmarshalJSON(data []byte) error {
	var decoded partitionMetadataJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	if decoded.CommittedHWMVersion == nil {
		return fmt.Errorf("%w: partition metadata is missing committed_hwm_version; clean bootstrap required", ErrUnsupportedRecoveryProtocol)
	}
	if *decoded.CommittedHWMVersion != CommittedHWMVersionCurrent {
		return fmt.Errorf("%w: committed_hwm_version %d is not supported", ErrUnsupportedRecoveryProtocol, *decoded.CommittedHWMVersion)
	}
	if decoded.CommittedHWM == nil {
		return fmt.Errorf("%w: committed_hwm_version requires a numeric committed_hwm", ErrUnsupportedRecoveryProtocol)
	}
	if decoded.LifecycleEpoch == 0 {
		return fmt.Errorf("%w: partition metadata is missing lifecycle_epoch; clean bootstrap required", ErrUnsupportedRecoveryProtocol)
	}
	*m = PartitionMetadata{
		Leader:            decoded.Leader,
		Replicas:          decoded.Replicas,
		ISR:               decoded.ISR,
		ISRRevision:       decoded.ISRRevision,
		LocalCommit:       decoded.LocalCommit,
		LocalISRChanged:   decoded.LocalISRChanged,
		RecoveryReplicas:  decoded.RecoveryReplicas,
		LeaderEpoch:       decoded.LeaderEpoch,
		PartitionCount:    decoded.PartitionCount,
		Idempotent:        decoded.Idempotent,
		LifecycleEpoch:    decoded.LifecycleEpoch,
		CommittedHWMKnown: true,
		CommittedHWM:      *decoded.CommittedHWM,
	}
	return nil
}

type TopicCommand struct {
	ReqID               string                 `json:"req_id,omitempty"`
	Definition          *topic.Definition      `json:"definition,omitempty"`
	Patch               *topic.DefinitionPatch `json:"patch,omitempty"`
	LeaderID            string                 `json:"leader_id,omitempty"`
	CommittedHWMVersion *int                   `json:"committed_hwm_version,omitempty"`
}

func (c TopicCommand) MarshalJSON() ([]byte, error) {
	type alias TopicCommand
	copy := c
	if copy.Definition == nil {
		return nil, fmt.Errorf("TOPIC command is missing the default definition")
	}
	if copy.CommittedHWMVersion == nil {
		version := CommittedHWMVersionCurrent
		copy.CommittedHWMVersion = &version
	}
	return json.Marshal(alias(copy))
}

type TopicConfigCommand struct {
	Name                   string `json:"name"`
	MinInSyncReplicas      *int   `json:"min_in_sync_replicas,omitempty"`
	ResetMinInSyncReplicas bool   `json:"reset_min_in_sync_replicas,omitempty"`
}

func (f *BrokerFSM) applyTopicCommand(jsonData string) interface{} {
	// Runtime coordinator and transaction references are validated before the
	// command is submitted. Raft replay must use committed FSM state only:
	// those runtimes may already contain records written after this command.
	var topicCmd TopicCommand
	decoder := json.NewDecoder(strings.NewReader(jsonData))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&topicCmd); err != nil {
		util.Error("FSM: Failed to unmarshal topic command: %v", err)
		return fmt.Errorf("%w: decode TOPIC command: %v; clean bootstrap required", ErrUnsupportedRecoveryProtocol, err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("%w: TOPIC command contains trailing data; clean bootstrap required", ErrUnsupportedRecoveryProtocol)
	}
	if topicCmd.CommittedHWMVersion == nil {
		return fmt.Errorf("%w: TOPIC command is missing committed_hwm_version; clean bootstrap required", ErrUnsupportedRecoveryProtocol)
	}
	if *topicCmd.CommittedHWMVersion != CommittedHWMVersionCurrent {
		return fmt.Errorf("%w: TOPIC committed_hwm_version %d is not supported", ErrUnsupportedRecoveryProtocol, *topicCmd.CommittedHWMVersion)
	}
	if topicCmd.Definition == nil {
		return fmt.Errorf("%w: TOPIC command is missing the default definition; clean bootstrap required", ErrUnsupportedRecoveryProtocol)
	}

	base := *topicCmd.Definition
	base, err := base.Normalize()
	if err != nil {
		return fmt.Errorf("invalid topic definition: %w", err)
	}
	topicName := base.Name
	var appliedDefinition topic.Definition

	stageResult := func() interface{} {
		f.mu.Lock()
		defer f.mu.Unlock()

		stagedTopics := copyTopicState(f.topicState)
		stagedPartitions := copyPartitionMetadataState(f.partitionMetadata)
		currentPartitions := 0
		currentTopic := stagedTopics[topicName]

		definition := base
		if base.InstanceID != "" && !f.supportsTruncateReceiptsLocked() {
			return fmt.Errorf("topic instance binding requires broker protocol %d", TruncateReceiptProtocolVersion)
		}
		if currentTopic != nil {
			currentPartitions = currentTopic.Partitions
			var patch topic.DefinitionPatch
			if topicCmd.Patch != nil {
				patch = *topicCmd.Patch
			}
			definition, err = topic.MergeDefinitionPatch(*currentTopic, patch, true)
			if err != nil {
				return err
			}
		} else if topicCmd.Patch != nil {
			definition, err = topic.MergeDefinitionPatch(base, *topicCmd.Patch, false)
			if err != nil {
				return err
			}
		}
		var previousRevision uint64
		if currentTopic != nil {
			previousRevision = currentTopic.Revision
		}
		definition, err = topic.BindInstance(definition, base.InstanceID, previousRevision)
		if err != nil {
			return err
		}
		if definition.Policy.Partitioner == topic.PartitionerFixedHashKey && !f.cooperativePartitionGrowthActivated {
			return fmt.Errorf("fixed hash routing requires cluster activation of cooperative partition growth")
		}
		if config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
			for _, broker := range f.brokers {
				if broker.Status == "active" && broker.LifecycleProtocol < DistributedCompactionProtocolVersion {
					return fmt.Errorf(
						"distributed compaction requires broker protocol %d on every active broker; broker %q advertises %d",
						DistributedCompactionProtocolVersion, broker.ID, broker.LifecycleProtocol,
					)
				}
			}
		}

		var brokers []string
		for id, info := range f.brokers {
			if info.Status == "active" {
				brokers = append(brokers, id)
			}
		}
		sort.Strings(brokers)

		if len(brokers) == 0 {
			util.Error("FSM: No active brokers available for topic creation")
			return fmt.Errorf("no active brokers")
		}

		if definition.Partitions <= 0 {
			util.Error("FSM: Invalid partition count %d for topic %s", definition.Partitions, topicName)
			return fmt.Errorf("invalid partition count: %d", definition.Partitions)
		}

		if topicCmd.LeaderID != "" {
			found := false
			for _, b := range brokers {
				if b == topicCmd.LeaderID {
					found = true
					break
				}
			}
			if !found {
				util.Error("FSM: Explicit leader %s not in active broker set %v", topicCmd.LeaderID, brokers)
				return fmt.Errorf("leader %s not in active broker set", topicCmd.LeaderID)
			}
		}

		replicationFactor := definition.ReplicationFactor
		if replicationFactor > len(brokers) {
			return fmt.Errorf(
				"replication factor %d requires %d active brokers; only %d available",
				replicationFactor,
				replicationFactor,
				len(brokers),
			)
		}
		if definition.Policy.MinInSyncReplicas != nil && *definition.Policy.MinInSyncReplicas > replicationFactor {
			return fmt.Errorf(
				"min_in_sync_replicas %d exceeds replication factor %d",
				*definition.Policy.MinInSyncReplicas,
				replicationFactor,
			)
		}

		ring := util.NewConsistentHashRing(150, nil)
		ring.Add(brokers...)

		for i := 0; i < currentPartitions; i++ {
			key := topicName + "-" + strconv.Itoa(i)
			if stagedPartitions[key] == nil {
				return fmt.Errorf("topic %q is missing partition metadata %d", topicName, i)
			}
		}
		for i := 0; i < currentPartitions; i++ {
			key := topicName + "-" + strconv.Itoa(i)
			stagedPartitions[key].PartitionCount = definition.Partitions
			stagedPartitions[key].LifecycleEpoch = definition.LifecycleEpoch
		}

		for i := currentPartitions; i < definition.Partitions; i++ {
			key := topicName + "-" + strconv.Itoa(i)

			assignedLeader := topicCmd.LeaderID
			var replicas []string
			if f.failureDomainPlacementActivated {
				var placementErr error
				replicas, placementErr = spreadReplicaDomains(ring.GetN(key, len(brokers)), f.brokers, assignedLeader, replicationFactor)
				if placementErr != nil {
					return fmt.Errorf("assign replicas for partition %s: %w", key, placementErr)
				}
				assignedLeader = replicas[0]
			} else if assignedLeader == "" {
				replicas = ring.GetN(key, replicationFactor)
				if len(replicas) == 0 {
					return fmt.Errorf("no replicas assigned for partition %s", key)
				}
				assignedLeader = replicas[0]
			} else {
				// Explicit leader: build replica set starting from leader
				replicas = ring.GetN(key, replicationFactor)
				// Ensure the explicit leader is in the replica set
				leaderFound := false
				for _, r := range replicas {
					if r == assignedLeader {
						leaderFound = true
						break
					}
				}
				if !leaderFound {
					replicas[len(replicas)-1] = assignedLeader
				}
			}

			isrCopy := append([]string(nil), replicas...)

			stagedPartitions[key] = &PartitionMetadata{
				PartitionCount:    definition.Partitions,
				Leader:            assignedLeader,
				LeaderEpoch:       1,
				CommittedHWMKnown: true,
				Idempotent:        definition.Idempotent,
				LifecycleEpoch:    definition.LifecycleEpoch,
				Replicas:          replicas,
				ISR:               isrCopy,
				ISRRevision:       1,
			}
			util.Info("FSM: Assigned leader %s to partition %s (replicas=%v)", assignedLeader, key, replicas)
		}

		stagedTopics[topicName] = copyTopicDefinition(&definition)
		if topicName == config.ConsumerOffsetsTopicName && currentTopic != nil {
			for name, b := range f.topicCleanupBoundaries {
				if b.MetadataInstance != currentTopic.InstanceID || b.MetadataEpoch != definition.LifecycleEpoch || len(b.Ends) == 0 {
					continue
				}
				b = b.Clone()
				b.MetadataInstance = definition.InstanceID
				for len(b.Ends) < definition.Partitions {
					b.Ends = append(b.Ends, 0)
				}
				f.topicCleanupBoundaries[name] = b
			}
		}
		if b := f.topicCleanupBoundaries[topicName]; b != nil && currentTopic != nil &&
			b.TopicInstance == currentTopic.InstanceID && b.TopicEpoch == definition.LifecycleEpoch {
			// Binding the first instance ID is a serialized definition update,
			// not a new truncate; retain its historical cut under the bound ID.
			b = b.Clone()
			b.TopicInstance = definition.InstanceID
			f.topicCleanupBoundaries[topicName] = b
		}
		f.partitionMetadata = stagedPartitions
		f.topicState = stagedTopics
		appliedDefinition = definition
		return nil
	}()
	if stageResult != nil {
		return stageResult
	}

	if err := f.materializeTopicCreate(&appliedDefinition); err != nil {
		util.Error("FSM: Failed to create topic '%s' in local manager: %v", topicName, err)
		return err
	}
	util.Info("FSM: Created topic '%s' with %d partitions", topicName, appliedDefinition.Partitions)
	return nil
}

func (f *BrokerFSM) applyTopicConfigCommand(jsonData string) interface{} {
	var command TopicConfigCommand
	if err := json.Unmarshal([]byte(jsonData), &command); err != nil {
		return fmt.Errorf("unmarshal topic config: %w", err)
	}
	if err := topic.ValidateName(command.Name); err != nil {
		return fmt.Errorf("invalid topic name: %w", err)
	}
	if command.ResetMinInSyncReplicas && command.MinInSyncReplicas != nil {
		return fmt.Errorf("min_in_sync_replicas set and reset are mutually exclusive")
	}
	if !command.ResetMinInSyncReplicas && command.MinInSyncReplicas == nil {
		return fmt.Errorf("min_in_sync_replicas is required")
	}

	f.mu.RLock()
	current := copyTopicDefinition(f.topicState[command.Name])
	replicationFactor := 0
	if current != nil {
		for partition := 0; partition < current.Partitions; partition++ {
			metadata := f.partitionMetadata[command.Name+"-"+strconv.Itoa(partition)]
			if metadata == nil || len(metadata.Replicas) == 0 {
				replicationFactor = 0
				break
			}
			if replicationFactor == 0 || len(metadata.Replicas) < replicationFactor {
				replicationFactor = len(metadata.Replicas)
			}
		}
	}
	f.mu.RUnlock()
	if current == nil {
		return fmt.Errorf("%w: %s", topic.ErrTopicNotFound, command.Name)
	}
	if replicationFactor < 1 {
		return fmt.Errorf("replication factor unavailable for topic %q", command.Name)
	}

	var value *int
	if !command.ResetMinInSyncReplicas {
		valueCopy := *command.MinInSyncReplicas
		if valueCopy < 1 || valueCopy > replicationFactor {
			return fmt.Errorf(
				"min_in_sync_replicas must be between 1 and replication factor %d",
				replicationFactor,
			)
		}
		value = &valueCopy
	}
	updated, err := topic.UpdateDefinitionMinInSyncReplicas(*current, value)
	if err != nil {
		return fmt.Errorf("invalid topic definition: %w", err)
	}

	f.mu.Lock()
	latest := f.topicState[command.Name]
	if latest == nil || latest.Revision != current.Revision || latest.LifecycleEpoch != current.LifecycleEpoch {
		f.mu.Unlock()
		return fmt.Errorf("%w for topic %q: authoritative definition changed during config update", topic.ErrTopicRevisionConflict, command.Name)
	}
	f.topicState[command.Name] = copyTopicDefinition(&updated)
	f.mu.Unlock()
	if err := f.materializeTopicCreate(&updated); err != nil {
		return fmt.Errorf("materialize topic config: %w", err)
	}
	return nil
}

func (f *BrokerFSM) applyTopicDeleteCommand(jsonData string) interface{} {
	var payload struct {
		Topic    string `json:"topic"`
		IfExists bool   `json:"if_exists,omitempty"`
	}
	if err := json.Unmarshal([]byte(jsonData), &payload); err != nil {
		util.Error("FSM: Failed to unmarshal topic delete command: %v", err)
		return err
	}
	if err := topic.ValidateName(payload.Topic); err != nil {
		return fmt.Errorf("invalid topic name: %w", err)
	}
	if payload.Topic == config.ConsumerOffsetsTopicName {
		return fmt.Errorf("cannot delete broker-owned internal consumer metadata topic")
	}

	f.mu.RLock()
	if f.hasPartitionLocalCommitAuthorityLocked(payload.Topic) {
		f.mu.RUnlock()
		return fmt.Errorf("%w for %s: deleting a local commit topic requires a fenced handoff", ErrPartitionCommitFenced, payload.Topic)
	}
	found := f.topicState[payload.Topic] != nil
	for key := range f.partitionMetadata {
		if idx := strings.LastIndex(key, "-"); idx != -1 && key[:idx] == payload.Topic {
			found = true
		}
	}
	f.mu.RUnlock()
	if !found && !payload.IfExists {
		return fmt.Errorf("%w: %s", topic.ErrTopicNotFound, payload.Topic)
	}
	f.mu.Lock()
	for key := range f.partitionMetadata {
		if idx := strings.LastIndex(key, "-"); idx != -1 && key[:idx] == payload.Topic {
			delete(f.partitionMetadata, key)
		}
	}
	delete(f.topicState, payload.Topic)
	delete(f.topicCleanupBoundaries, payload.Topic)
	delete(f.producerState, payload.Topic)
	f.mu.Unlock()

	if err := f.materializeTopicDelete(payload.Topic); err != nil {
		util.Warn("FSM: Topic '%s' was logically deleted with pending local storage cleanup: %v", payload.Topic, err)
		return topic.DeleteResult{Deleted: found, CleanupPending: true}
	}
	util.Info("FSM: Deleted topic '%s'", payload.Topic)
	if !found {
		return topic.DeleteResult{Deleted: false}
	}
	return nil
}

func (f *BrokerFSM) applyTopicTruncateCommand(jsonData string) interface{} {
	var payload struct {
		Topic            string `json:"topic"`
		ExpectedRevision uint64 `json:"expected_revision"`
		ExpectedInstance string `json:"expected_instance,omitempty"`
	}
	if err := json.Unmarshal([]byte(jsonData), &payload); err != nil {
		return err
	}
	if err := topic.ValidateName(payload.Topic); err != nil {
		return fmt.Errorf("invalid topic name: %w", err)
	}
	if payload.Topic == config.ConsumerOffsetsTopicName {
		return fmt.Errorf("cannot truncate broker-owned internal consumer metadata topic")
	}
	if payload.ExpectedRevision == 0 {
		return fmt.Errorf("expected_revision must be greater than zero")
	}

	f.mu.RLock()
	if f.hasPartitionLocalCommitAuthorityLocked(payload.Topic) {
		f.mu.RUnlock()
		return fmt.Errorf("%w for %s: truncating a local commit topic requires a fenced handoff", ErrPartitionCommitFenced, payload.Topic)
	}
	current := copyTopicDefinition(f.topicState[payload.Topic])
	if payload.ExpectedInstance != "" && !f.supportsTruncateReceiptsLocked() {
		f.mu.RUnlock()
		return fmt.Errorf("truncate receipt requires broker protocol %d", TruncateReceiptProtocolVersion)
	}
	for _, broker := range f.brokers {
		if broker.Status == "active" && broker.LifecycleProtocol < TopicLifecycleProtocolVersion {
			f.mu.RUnlock()
			return fmt.Errorf(
				"topic truncate requires lifecycle protocol %d on every active broker; broker %q advertises %d",
				TopicLifecycleProtocolVersion, broker.ID, broker.LifecycleProtocol,
			)
		}
	}
	f.mu.RUnlock()
	if current == nil {
		return fmt.Errorf("%w: %s", topic.ErrTopicNotFound, payload.Topic)
	}
	replay, err := current.CheckTruncate(payload.ExpectedRevision, payload.ExpectedInstance)
	if err != nil {
		return err
	}
	if replay {
		return f.truncateReplayResult(*current)
	}
	if current.Revision == math.MaxUint64 || current.LifecycleEpoch == math.MaxUint64 {
		return fmt.Errorf("topic lifecycle counter overflow for %q", payload.Topic)
	}

	target := *current
	target.Revision++
	target.LifecycleEpoch++
	if payload.ExpectedInstance != "" {
		target.TruncateRevision, target.TruncateEpoch = target.Revision, target.LifecycleEpoch
	} else {
		target.TruncateRevision, target.TruncateEpoch = 0, 0
	}
	f.mu.Lock()
	latest := f.topicState[payload.Topic]
	if latest == nil || latest.Revision != current.Revision || latest.LifecycleEpoch != current.LifecycleEpoch {
		f.mu.Unlock()
		return fmt.Errorf("%w for topic %q: authoritative definition changed during truncate", topic.ErrTopicRevisionConflict, payload.Topic)
	}
	stagedPartitions := copyPartitionMetadataState(f.partitionMetadata)
	for key, metadata := range stagedPartitions {
		idx := strings.LastIndex(key, "-")
		if idx == -1 || key[:idx] != payload.Topic || metadata == nil {
			continue
		}
		if metadata.LeaderEpoch == math.MaxInt {
			f.mu.Unlock()
			return fmt.Errorf("leader epoch overflow for partition %q", key)
		}
		metadata.CommittedHWM = 0
		metadata.CommittedHWMKnown = true
		metadata.RecoveryReplicas = nil
		metadata.LeaderEpoch++
		metadata.LifecycleEpoch = target.LifecycleEpoch
	}
	stagedLogs := make(map[uint64]*ReplicationEntry, len(f.logs))
	for index, entry := range f.logs {
		if entry != nil && entry.Topic == payload.Topic {
			continue
		}
		stagedLogs[index] = entry
	}
	f.partitionMetadata = stagedPartitions
	f.logs = stagedLogs
	delete(f.producerState, payload.Topic)
	f.topicState[payload.Topic] = copyTopicDefinition(&target)
	f.captureTopicCleanupBoundaryLocked(target)
	f.mu.Unlock()

	result := topic.TruncateResult{Topic: payload.Topic, Truncated: true, Definition: target}
	if err := f.materializeTopicTruncate(&target); err != nil {
		util.Warn("FSM: Topic %q truncate committed with pending local materialization: %v", payload.Topic, err)
		result.CleanupPending = true
		return result
	}
	return result
}

func (f *BrokerFSM) applyPartitionCommand(jsonData string) interface{} {
	parts := strings.SplitN(jsonData, ":", 2)
	if len(parts) != 2 {
		util.Error("FSM: Invalid partition command format: %s", jsonData)
		return fmt.Errorf("invalid partition command format")
	}

	key := parts[0]
	var metadata PartitionMetadata
	if err := json.Unmarshal([]byte(parts[1]), &metadata); err != nil {
		util.Error("FSM: Failed to unmarshal partition metadata for %s: %v", key, err)
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if current := f.partitionMetadata[key]; current != nil {
		if f.consumerEmptyISRActivated && strings.HasPrefix(key, config.ConsumerOffsetsTopicName+"-") {
			if metadata.ISRRevision != current.ISRRevision || !sameStringSet(current.Replicas, metadata.Replicas) ||
				!containsAllStrings(current.ISR, metadata.ISR) {
				return fmt.Errorf("%w for %s: stale or expanding certified consumer ISR refresh", ErrPartitionCommitFenced, key)
			}
			metadata.RecoveryReplicas = append([]string(nil), current.RecoveryReplicas...)
		}
		if current.LocalCommit {
			if !sameStringSet(current.Replicas, metadata.Replicas) || !containsAllStrings(current.ISR, metadata.ISR) ||
				(metadata.Leader != current.Leader && !containsString(current.ISR, metadata.Leader)) {
				return fmt.Errorf("%w for %s: local commit ISR expansion requires a fenced handoff", ErrPartitionCommitFenced, key)
			}
			metadata.LocalCommit = true
			metadata.LocalISRChanged = current.LocalISRChanged
			metadata.CommittedHWM = current.CommittedHWM
		} else if metadata.LocalCommit || metadata.LocalISRChanged {
			return ErrPartitionCommitFenced
		}
		if metadata.LeaderEpoch < current.LeaderEpoch {
			return fmt.Errorf("stale leader epoch for %s: current=%d requested=%d", key, current.LeaderEpoch, metadata.LeaderEpoch)
		}
		if metadata.Leader != current.Leader && metadata.LeaderEpoch <= current.LeaderEpoch {
			return fmt.Errorf("leader change for %s must advance epoch: current=%d requested=%d", key, current.LeaderEpoch, metadata.LeaderEpoch)
		}
		if metadata.CommittedHWMKnown && current.CommittedHWMKnown && metadata.CommittedHWM < current.CommittedHWM {
			return fmt.Errorf("committed HWM regression for %s: current=%d requested=%d", key, current.CommittedHWM, metadata.CommittedHWM)
		}
		if metadata.LifecycleEpoch != current.LifecycleEpoch {
			return fmt.Errorf("stale topic lifecycle epoch for %s: current=%d requested=%d", key, current.LifecycleEpoch, metadata.LifecycleEpoch)
		}
		metadata.ISRRevision = current.ISRRevision
		if isrMembershipChanged(current.ISR, metadata.ISR) {
			metadata.bumpISRRevision()
		}
	} else {
		if metadata.LocalCommit || metadata.LocalISRChanged {
			return ErrPartitionCommitFenced
		}
		metadata.ISRRevision = 1
	}
	f.partitionMetadata[key] = &metadata
	util.Debug("FSM: Updated partition metadata for %s", key)
	return nil
}

type partitionCommitCommand struct {
	ConsumerRoute  *types.ConsumerMetadataRoute `json:"consumer_route,omitempty"`
	Topic          string                       `json:"topic"`
	Partition      int                          `json:"partition"`
	Leader         string                       `json:"leader"`
	LeaderEpoch    int                          `json:"leader_epoch"`
	HWM            uint64                       `json:"hwm"`
	LifecycleEpoch uint64                       `json:"lifecycle_epoch,omitempty"`
}

// applyPartitionCommitCommand decodes and applies the committed partition watermark, with a test-only pre-apply boundary.
func (f *BrokerFSM) applyPartitionCommitCommand(jsonData string) interface{} {
	var cmd partitionCommitCommand
	if err := json.Unmarshal([]byte(jsonData), &cmd); err != nil {
		return fmt.Errorf("unmarshal partition commit: %w", err)
	}
	key := fmt.Sprintf("%s-%d", cmd.Topic, cmd.Partition)
	if err := faultpoint.PauseOffset("partition-commit", cmd.Topic, cmd.Partition, cmd.HWM); err != nil {
		return err
	}

	f.mu.Lock()
	if err := f.validateConsumerMetadataRouteLocked(cmd.Topic, cmd.Partition, cmd.ConsumerRoute); err != nil {
		f.mu.Unlock()
		return err
	}
	metadata := f.partitionMetadata[key]
	if metadata == nil {
		f.mu.Unlock()
		return fmt.Errorf("partition metadata %s not found", key)
	}
	if metadata.LocalCommit {
		f.mu.Unlock()
		return fmt.Errorf("%w for %s: partition owns commit authority", ErrPartitionCommitFenced, key)
	}
	if cmd.Leader != metadata.Leader {
		f.mu.Unlock()
		return fmt.Errorf("%w for %s: current=%s requested=%s", ErrPartitionCommitFenced, key, metadata.Leader, cmd.Leader)
	}
	if cmd.LeaderEpoch != metadata.LeaderEpoch {
		f.mu.Unlock()
		return fmt.Errorf("%w for %s: current_epoch=%d requested_epoch=%d", ErrPartitionCommitFenced, key, metadata.LeaderEpoch, cmd.LeaderEpoch)
	}
	if cmd.HWM < metadata.CommittedHWM {
		f.mu.Unlock()
		return fmt.Errorf("committed HWM regression for %s: current=%d requested=%d", key, metadata.CommittedHWM, cmd.HWM)
	}
	if cmd.LifecycleEpoch == 0 {
		f.mu.Unlock()
		return fmt.Errorf("missing topic lifecycle epoch for %s", key)
	}
	if cmd.LifecycleEpoch != metadata.LifecycleEpoch {
		f.mu.Unlock()
		return fmt.Errorf("stale topic lifecycle epoch for %s: current=%d requested=%d", key, metadata.LifecycleEpoch, cmd.LifecycleEpoch)
	}
	metadata.CommittedHWM = cmd.HWM
	metadata.CommittedHWMKnown = true
	tm := f.tm
	f.mu.Unlock()

	if tm == nil {
		return nil
	}
	t := tm.GetTopic(cmd.Topic)
	if t == nil {
		return nil
	}
	p, err := t.GetPartition(cmd.Partition)
	if err != nil {
		return nil
	}
	if err := p.ApplyReplicaHWM(cmd.HWM); err != nil {
		util.Warn("FSM: Replica has not caught up to committed HWM for %s: %v", key, err)
		return nil
	}
	p.FlushCommittedData(cmd.HWM)
	return nil
}

func (f *BrokerFSM) applyGroupSyncCommand(jsonData string) interface{} {
	var cmd struct {
		ReqID           string         `json:"req_id,omitempty"`
		Type            string         `json:"type"`
		Group           string         `json:"group"`
		Member          string         `json:"member"`
		Members         []string       `json:"members"`
		Topic           string         `json:"topic"`
		Topics          []string       `json:"topics"`
		TopicPattern    string         `json:"topic_pattern"`
		Generation      *int           `json:"generation"`
		PartitionCount  int            `json:"partition_count"`
		PartitionCounts map[string]int `json:"partition_counts"`
	}

	if err := decodeStrictJSON([]byte(jsonData), &cmd); err != nil {
		util.Error("Failed to unmarshal group sync: %v", err)
		return err
	}

	if f.cd == nil {
		return fmt.Errorf("coordinator not ready")
	}

	switch cmd.Type {
	case "REGISTER":
		if len(cmd.Topics) > 0 || cmd.TopicPattern != "" {
			if cmd.Group == "" || len(cmd.Topics) == 0 || len(cmd.PartitionCounts) != len(cmd.Topics) {
				return fmt.Errorf("GROUP_SYNC REGISTER subscription requires group, topics, and partition_counts")
			}
			if f.tm == nil {
				return fmt.Errorf("topic manager not available in FSM")
			}
			for _, topicName := range cmd.Topics {
				t := f.tm.GetTopic(topicName)
				if t == nil {
					return fmt.Errorf("topic '%s' not found during group registration", topicName)
				}
				if requested := cmd.PartitionCounts[topicName]; requested != len(t.Partitions) {
					return fmt.Errorf("partition count mismatch for topic %s: requested=%d actual=%d", topicName, requested, len(t.Partitions))
				}
			}
			return f.cd.RegisterGroupSubscriptionFromFSM(cmd.Group, cmd.Topics, cmd.TopicPattern, cmd.PartitionCounts)
		}
		if cmd.Group == "" || cmd.Topic == "" || cmd.PartitionCount <= 0 {
			return fmt.Errorf("GROUP_SYNC REGISTER requires group, topic, and positive partition_count")
		}
		if f.tm == nil {
			return fmt.Errorf("topic manager not available in FSM")
		}
		t := f.tm.GetTopic(cmd.Topic)
		if t == nil {
			return fmt.Errorf("topic '%s' not found during group registration", cmd.Topic)
		}
		partitionCount := len(t.Partitions)
		if cmd.PartitionCount != partitionCount {
			return fmt.Errorf("partition count mismatch for topic %s: requested=%d actual=%d", cmd.Topic, cmd.PartitionCount, partitionCount)
		}
		if err := f.cd.RegisterGroupFromFSM(cmd.Topic, cmd.Group, partitionCount); err != nil {
			return err
		}
		util.Info("FSM: Registered group %s for topic %s", cmd.Group, cmd.Topic)
		return nil
	case "JOIN":
		if cmd.Group != "" && cmd.Member != "" && cmd.Topic == "" {
			return f.cd.JoinGroupFromFSM(cmd.Group, cmd.Member, "", 0)
		}
		if cmd.Group == "" || cmd.Topic == "" || cmd.Member == "" || cmd.PartitionCount <= 0 {
			return fmt.Errorf("GROUP_SYNC JOIN requires group, topic, member, and positive partition_count")
		}
		if f.tm == nil {
			return fmt.Errorf("topic manager not available in FSM")
		}
		t := f.tm.GetTopic(cmd.Topic)
		if t == nil {
			return fmt.Errorf("topic '%s' not found during group join", cmd.Topic)
		}
		partitionCount := len(t.Partitions)
		if cmd.PartitionCount != partitionCount {
			return fmt.Errorf("partition count mismatch for topic %s: requested=%d actual=%d", cmd.Topic, cmd.PartitionCount, partitionCount)
		}
		return f.cd.JoinGroupFromFSM(cmd.Group, cmd.Member, cmd.Topic, partitionCount)
	case "LEAVE":
		if cmd.Group == "" || cmd.Member == "" {
			return fmt.Errorf("GROUP_SYNC LEAVE requires group and member")
		}
		if cmd.Generation == nil {
			return fmt.Errorf("missing generation for group leave")
		}
		return f.cd.RemoveConsumerForGenerationFromFSM(cmd.Group, cmd.Member, *cmd.Generation)
	case "EXPIRE":
		if cmd.Group == "" {
			return fmt.Errorf("missing group for group expiration")
		}
		if cmd.Generation == nil {
			return fmt.Errorf("missing generation for group expiration")
		}
		if len(cmd.Members) == 0 {
			return fmt.Errorf("missing members for group expiration")
		}
		return f.cd.ExpireConsumersFromFSM(cmd.Group, *cmd.Generation, cmd.Members)
	default:
		return fmt.Errorf("unsupported GROUP_SYNC type %q", cmd.Type)
	}
}

func (f *BrokerFSM) applyRegisterCommand(jsonData string) interface{} {
	var info BrokerInfo
	if err := json.Unmarshal([]byte(jsonData), &info); err != nil {
		util.Error("FSM: Failed to unmarshal registration: %v", err)
		return err
	}
	shardCount := info.TransactionCoordinatorShards
	if err := config.ValidateBrokerFailureDomain(info.FailureDomain); err != nil {
		return err
	}
	if shardCount == 0 {
		shardCount = f.configuredTransactionCoordinatorShardCount
	}
	// This is a registration compatibility field, not public broker metadata.
	// The authoritative cluster value is stored separately in the FSM state.
	info.TransactionCoordinatorShards = 0

	f.mu.Lock()
	if f.consumerEmptyISRActivated && (info.RecoveryProtocol < ConsumerEmptyISRRecoveryProtocolVersion || info.IncarnationID == "" || info.ConsumerRecoveryDefaultMinISR < 1) {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=consumer_empty_isr_recovery_protocol")
	}
	if (!info.PartitionCommitEvidence || !info.PartitionLocalCommit || !info.PartitionLocalReadmission) && f.hasPartitionLocalCommitAuthorityLocked("") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced broker=%s reason=partition_local_commit_authority", info.ID)
	}
	if f.failureDomainPlacementActivated && (info.LifecycleProtocol < FailureDomainPlacementProtocolVersion ||
		info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "" || info.FailureDomain == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=failure_domain_placement_protocol")
	}
	if previous := f.brokers[info.ID]; f.failureDomainPlacementActivated && previous != nil &&
		previous.FailureDomain != "" && previous.FailureDomain != info.FailureDomain {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=failure_domain_changed")
	}
	if f.cooperativePartitionGrowthActivated && (info.LifecycleProtocol < CooperativePartitionGrowthProtocolVersion || info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=cooperative_partition_growth_protocol")
	}
	if f.consumerTransactionHistoryActivated && (info.LifecycleProtocol < ConsumerTransactionHistoryProtocolVersion || info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=consumer_transaction_history_protocol")
	}
	if f.consumerHistoryActivated && (info.LifecycleProtocol < ConsumerHistoryProtocolVersion || info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=consumer_history_protocol")
	}
	if f.cooperativeConsumerActivated && (info.LifecycleProtocol < CooperativeConsumerProtocolVersion || info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=cooperative_consumer_protocol")
	}
	if f.retentionTimeActivated && (info.LifecycleProtocol < RetentionTimeProtocolVersion || info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced reason=retention_time_protocol")
	}
	if f.offsetReservationsActivated && info.LifecycleProtocol < OffsetReservationsProtocolVersion {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced broker=%s reason=offset_reservations_protocol required=%d", info.ID, OffsetReservationsProtocolVersion)
	}
	if f.consumerMetadataRoutingActivated && (info.RecoveryProtocol < BootstrapRecoveryProtocolVersion || info.LifecycleProtocol < ReplicaGapRecoveryProtocolVersion || info.IncarnationID == "") {
		f.mu.Unlock()
		return fmt.Errorf("broker_registration_fenced broker=%s reason=consumer_metadata_routing", info.ID)
	}
	if info.LifecycleProtocol < TruncateReceiptProtocolVersion {
		for _, definition := range f.topicState {
			if definition != nil && definition.InstanceID != "" {
				f.mu.Unlock()
				return fmt.Errorf("broker_registration_fenced broker=%s reason=truncate_receipt_protocol required=%d", info.ID, TruncateReceiptProtocolVersion)
			}
		}
	}
	if info.LifecycleProtocol < ReplicaGapRecoveryProtocolVersion {
		for _, metadata := range f.partitionMetadata {
			if metadata != nil && len(metadata.RecoveryReplicas) > 0 {
				f.mu.Unlock()
				return fmt.Errorf("broker_registration_fenced broker=%s reason=replica_gap_recovery_protocol required=%d", info.ID, ReplicaGapRecoveryProtocolVersion)
			}
		}
	}
	if f.retiredBrokerIncarnations == nil {
		f.retiredBrokerIncarnations = make(map[string]map[string]struct{})
	}
	if shardCount != f.configuredTransactionCoordinatorShardCount {
		configuredShardCount := f.configuredTransactionCoordinatorShardCount
		f.mu.Unlock()
		return fmt.Errorf("transaction coordinator shard count mismatch: broker=%s configured=%d cluster=%d", info.ID, shardCount, configuredShardCount)
	}
	if previous := f.brokers[info.ID]; previous != nil {
		// A registration without an incarnation is retained for compatibility
		// with metadata written before broker-process fencing existed. A new
		// non-empty ID starts the next broker process incarnation atomically in
		// the Raft FSM.  It must be accepted even while the previous record is
		// active: a restarted broker cannot first make its old process mark
		// itself inactive.  The durable epoch then fences the previous process's
		// heartbeats and leaves every router with one membership view.
		if info.IncarnationID == "" {
			// Once a broker ID has moved to an incarnation-aware registration,
			// an older binary must not be able to refresh that registration
			// without proving the current process identity.
			if previous.IncarnationID != "" {
				f.mu.Unlock()
				return fmt.Errorf("broker_registration_fenced broker=%s reason=missing_incarnation_id", info.ID)
			}
			info.IncarnationID = previous.IncarnationID
			info.IncarnationEpoch = previous.IncarnationEpoch
		} else if info.IncarnationID != previous.IncarnationID {
			if brokerIncarnationRetired(f.retiredBrokerIncarnations[info.ID], info.IncarnationID) {
				f.mu.Unlock()
				return fmt.Errorf("broker_registration_fenced broker=%s reason=retired_incarnation incarnation_id=%s", info.ID, info.IncarnationID)
			}
			info.IncarnationEpoch = previous.IncarnationEpoch + 1
			if previous.IncarnationID != "" {
				if f.retiredBrokerIncarnations[info.ID] == nil {
					f.retiredBrokerIncarnations[info.ID] = make(map[string]struct{})
				}
				f.retiredBrokerIncarnations[info.ID][previous.IncarnationID] = struct{}{}
			}
		} else if info.IncarnationEpoch < previous.IncarnationEpoch {
			info.IncarnationEpoch = previous.IncarnationEpoch
		}
	} else if info.IncarnationID != "" && info.IncarnationEpoch == 0 {
		info.IncarnationEpoch = 1
	}
	if f.transactionCoordinatorShardCount == 0 {
		f.transactionCoordinatorShardCount = shardCount
	}
	if shardCount != f.transactionCoordinatorShardCount {
		clusterShardCount := f.transactionCoordinatorShardCount
		f.mu.Unlock()
		return fmt.Errorf("transaction coordinator shard count mismatch: broker=%s configured=%d cluster=%d", info.ID, shardCount, clusterShardCount)
	}
	if previous := f.brokers[info.ID]; previous != nil &&
		(previous.IncarnationID != info.IncarnationID || previous.IncarnationEpoch != info.IncarnationEpoch) {
		for key, metadata := range f.partitionMetadata {
			if metadata != nil && containsString(metadata.ISR, info.ID) {
				name, _, _ := splitPartitionMetadataKey(key)
				definition := f.topicState[name]
				if f.consumerEmptyISRActivated && name == config.ConsumerOffsetsTopicName && !metadata.LocalCommit && definition != nil &&
					config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
					// A proof pin belonged to the previous process. The new process
					// must recover its membership from committed evidence again.
					metadata.setISR(removeString(metadata.ISR, info.ID))
					if !containsString(metadata.RecoveryReplicas, info.ID) {
						metadata.RecoveryReplicas = append(metadata.RecoveryReplicas, info.ID)
					}
				} else {
					metadata.bumpISRRevision()
				}
			}
		}
	}
	f.brokers[info.ID] = &info
	if f.consumerEmptyISRActivated {
		// A higher broker default can strengthen recovery authority. A local
		// configuration change must never lower the replicated minimum.
		f.consumerEmptyISRMinISR = max(f.consumerEmptyISRMinISR, info.ConsumerRecoveryDefaultMinISR)
	}
	changed := f.reconcileTransactionCoordinatorShardsLocked()
	f.mu.Unlock()
	if len(changed) > 0 {
		f.notifyTransactionCoordinatorChange(changed)
	}

	util.Info("FSM: Member %s added to registry", info.ID)
	return nil
}

func (f *BrokerFSM) applyDeregisterCommand(jsonData string) interface{} {
	var info struct {
		ID               string `json:"id"`
		IncarnationID    string `json:"incarnation_id,omitempty"`
		IncarnationEpoch uint64 `json:"incarnation_epoch,omitempty"`
	}
	if err := json.Unmarshal([]byte(jsonData), &info); err != nil {
		util.Error("FSM: Failed to unmarshal deregistration: %v", err)
		return err
	}

	f.mu.Lock()
	if b, ok := f.brokers[info.ID]; ok {
		if b.IncarnationID != "" && (info.IncarnationID != b.IncarnationID || info.IncarnationEpoch != b.IncarnationEpoch) {
			f.mu.Unlock()
			return fmt.Errorf("broker_deregistration_fenced broker=%s expected_incarnation=%s expected_epoch=%d", info.ID, b.IncarnationID, b.IncarnationEpoch)
		}
		b.Status = "inactive"
		util.Info("FSM: Member %s marked as inactive", info.ID)
	}
	changed := f.reconcileTransactionCoordinatorShardsLocked()
	f.mu.Unlock()
	if len(changed) > 0 {
		f.notifyTransactionCoordinatorChange(changed)
	}
	return nil
}

func brokerIncarnationRetired(retired map[string]struct{}, incarnationID string) bool {
	_, exists := retired[incarnationID]
	return exists
}

func (f *BrokerFSM) handleUnknownCommand(data string) interface{} {
	preview := data
	if len(preview) > 20 {
		preview = preview[:20]
	}
	util.Error("Unknown log entry type: %s", preview)
	return fmt.Errorf("unknown command: %s", preview)
}

// applyMessageCommand is defined in fsm_replication.go and is not duplicated here.
