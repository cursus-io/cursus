package topic

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/stream"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

var ErrTopicNotFound = errors.New("topic not found")
var ErrTopicDeleteBlocked = errors.New("topic delete blocked")

// DeleteResult reports the committed logical deletion and whether node-local
// physical cleanup still needs reconciliation.
type DeleteResult struct {
	Deleted        bool
	CleanupPending bool
}

type StreamManager interface {
	AddStream(key string, streamConn *stream.StreamConnection, readFn func(offset uint64, max int) ([]types.Message, error)) error
	RemoveStream(key string)
	GetStreamsForPartition(topic string, partition int) []*stream.StreamConnection
	StopStream(key string)
}

type TopicManager struct {
	retentionTimeGate     func() bool
	topics                map[string]*Topic
	deleting              map[string]bool
	pendingTruncations    map[string]Definition
	stopCh                chan struct{}
	hp                    HandlerProvider
	stopOnce              sync.Once
	mu                    sync.RWMutex
	cfg                   *config.Config
	StreamManager         StreamManager
	coordinator           *coordinator.Coordinator
	txnResolver           TransactionDecisionResolver
	metadataStore         *topicMetadataStore
	deleteHook            func(string) error
	truncatePhase         func(string) // test-only process-crash observer; installed before use
	compactionGate        func(topic string, partition int) (bool, string)
	snapshotRetentionHook func(string)

	metadataLoadFailure             string
	metadataRestoredTopicCount      int
	metadataOrphanTopicCount        int
	metadataDurabilityWarning       string
	metadataDurabilityWarningsTotal uint64
}

// SetDeleteHook registers cleanup for derived per-topic state that must be
// closed before physical topic storage is removed.
func (tm *TopicManager) SetDeleteHook(hook func(string) error) {
	if tm == nil {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.deleteHook = hook
}

// HandlerProvider defines an interface to provide disk handlers.
type HandlerProvider interface {
	GetHandler(topic string, partitionID int) (types.StorageHandler, error)
}

type existingPartitionProvider interface {
	ExistingPartitionCount(topic string) (int, error)
}

type topicHandlerCloser interface {
	CloseTopicHandlers(topic string)
}

type topicStorageRemover interface {
	RemoveTopicStorage(path string) error
}

func (tm *TopicManager) SetCoordinator(cd *coordinator.Coordinator) {
	tm.coordinator = cd
}

func (tm *TopicManager) SetTransactionDecisionResolver(resolver TransactionDecisionResolver) {
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tm.txnResolver = resolver
	for _, t := range tm.topics {
		t.SetTransactionDecisionResolver(resolver)
	}
}

func (tm *TopicManager) SetDistributedCompactionGate(gate func(topic string, partition int) (bool, string)) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.compactionGate = gate
	for _, value := range tm.topics {
		value.SetDistributedCompactionGate(gate)
	}
}

func NewTopicManager(cfg *config.Config, hp HandlerProvider, sm StreamManager) *TopicManager {
	tm := &TopicManager{
		topics:             make(map[string]*Topic),
		deleting:           make(map[string]bool),
		pendingTruncations: make(map[string]Definition),
		stopCh:             make(chan struct{}),
		hp:                 hp,
		cfg:                cfg,
		StreamManager:      sm,
		metadataStore:      newTopicMetadataStore(cfg, hp),
	}
	return tm
}

func (tm *TopicManager) CreateTopic(name string, partitionCount int, idempotent bool, eventSourcing bool) error {
	policy := DefaultDefinition(name, tm.cfg).Policy
	return tm.CreateTopicWithPolicy(name, partitionCount, idempotent, eventSourcing, policy)
}

func (tm *TopicManager) CreateTopicWithPolicy(name string, partitionCount int, idempotent bool, eventSourcing bool, policy Policy) error {
	defaults := DefaultDefinition(name, tm.cfg)
	defaults.Partitions = partitionCount
	defaults.Idempotent = idempotent
	defaults.EventSourcing = eventSourcing
	defaults.Policy = policy
	cleanupPolicy := policy.CleanupPolicy
	retentionHours := policy.RetentionHours
	retentionBytes := policy.RetentionBytes
	partitioner := policy.Partitioner
	authPolicy := policy.AuthPolicy
	readACL := append([]string(nil), policy.ReadACL...)
	writeACL := append([]string(nil), policy.WriteACL...)
	patch := DefinitionPatch{
		Partitions:     &partitionCount,
		CleanupPolicy:  &cleanupPolicy,
		RetentionHours: &retentionHours,
		RetentionBytes: &retentionBytes,
		Partitioner:    &partitioner,
		AuthPolicy:     &authPolicy,
		ReadACL:        &readACL,
		WriteACL:       &writeACL,
	}
	_, err := tm.CreateTopicWithPatch(defaults, patch)
	return err
}

// CreateTopicWithPatch creates a missing topic from defaults or atomically
// patches an existing definition using only fields present in patch.
func (tm *TopicManager) CreateTopicWithPatch(defaults Definition, patch DefinitionPatch) (Definition, error) {
	defaults, err := defaults.Normalize()
	if err != nil {
		return Definition{}, err
	}
	internalMetadata := defaults.Name == config.ConsumerOffsetsTopicName
	if internalMetadata {
		defaults.Idempotent = false
		defaults.EventSourcing = false
		defaults.Policy = ConsumerMetadataPolicy()
		patch = internalTopicPatch(patch)
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.deleting[defaults.Name] {
		return Definition{}, fmt.Errorf("topic %q is being deleted", defaults.Name)
	}
	if _, pending := tm.pendingTruncations[defaults.Name]; pending {
		return Definition{}, fmt.Errorf("topic %q lifecycle cleanup is pending", defaults.Name)
	}

	if existing := tm.topics[defaults.Name]; existing != nil {
		current := existing.Definition()
		if internalMetadata && (current.Idempotent || current.EventSourcing) {
			return Definition{}, fmt.Errorf("internal consumer metadata topic has incompatible mode")
		}
		target, mergeErr := MergeDefinitionPatch(current, patch, true)
		if mergeErr != nil {
			return Definition{}, mergeErr
		}
		target, mergeErr = BindInstance(target, defaults.InstanceID, current.Revision)
		if mergeErr != nil {
			return Definition{}, mergeErr
		}
		if internalMetadata {
			target.Idempotent = false
			target.EventSourcing = false
			target.Policy = ConsumerMetadataPolicy()
		}
		if !internalMetadata {
			if err := validateCleanupPolicyForTopic(target.Policy, tm.cfg, target.EventSourcing); err != nil {
				return Definition{}, err
			}
		}
		if err := ValidateTargetCapacity(tm.cfg, tm.definitionsLocked(nil, ""), target); err != nil {
			return Definition{}, err
		}
		if err := existing.applyFullDefinition(target, tm.hp, tm.persistDefinitionLocked); err != nil {
			return Definition{}, fmt.Errorf("update topic '%s': %w", defaults.Name, err)
		}
		if target.Partitions > current.Partitions {
			util.Info("topic '%s' partitions increased: %d -> %d", defaults.Name, current.Partitions, target.Partitions)
		} else {
			util.Info("topic '%s' already exists with %d partitions", defaults.Name, current.Partitions)
		}
		return target, nil
	}

	target, err := MergeDefinitionPatch(defaults, patch, false)
	if err != nil {
		return Definition{}, err
	}
	if internalMetadata {
		target.Idempotent = false
		target.EventSourcing = false
		target.Policy = ConsumerMetadataPolicy()
	}
	if !internalMetadata {
		if err := validateCleanupPolicyForTopic(target.Policy, tm.cfg, target.EventSourcing); err != nil {
			return Definition{}, err
		}
	}
	if err := ValidateTargetCapacity(tm.cfg, tm.definitionsLocked(nil, ""), target); err != nil {
		return Definition{}, err
	}
	if err := tm.rejectOrphanedStorageLocked(target.Name); err != nil {
		return Definition{}, err
	}
	created, err := newTopicWithDefinition(target, tm.hp, tm.cfg, tm.StreamManager)
	if err != nil {
		util.Error("failed to create topic '%s': %v", target.Name, err)
		return Definition{}, fmt.Errorf("failed to create topic '%s': %w", target.Name, err)
	}
	created.SetTransactionDecisionResolver(tm.txnResolver)
	created.SetDistributedCompactionGate(tm.compactionGate)
	created.setRetentionTimeGate(tm.retentionTimeGate)
	if err := tm.persistDefinitionLocked(target); err != nil {
		closePartiallyInitializedTopic(target.Name, tm.hp, created.Partitions)
		return Definition{}, err
	}
	tm.topics[target.Name] = created
	return target, nil
}

func internalTopicPatch(patch DefinitionPatch) DefinitionPatch {
	return DefinitionPatch{Partitions: patch.Partitions}
}

// ApplyDefinition materializes an authoritative complete definition, such as
// one already serialized by the Raft FSM.
func (tm *TopicManager) ApplyDefinition(raw Definition) error {
	definition, err := raw.Normalize()
	if err != nil {
		return err
	}
	internalMetadata := definition.Name == config.ConsumerOffsetsTopicName
	if internalMetadata {
		definition.Idempotent = false
		definition.EventSourcing = false
		definition.Policy = ConsumerMetadataPolicy()
	} else if err := validateCleanupPolicyForTopic(definition.Policy, tm.cfg, definition.EventSourcing); err != nil {
		return err
	}

	tm.mu.Lock()
	var refreshHook func(string)
	defer func() {
		tm.mu.Unlock()
		if refreshHook != nil {
			go refreshHook(definition.Name)
		}
	}()
	if tm.deleting[definition.Name] {
		return fmt.Errorf("topic %q is being deleted", definition.Name)
	}
	if _, pending := tm.pendingTruncations[definition.Name]; pending {
		return fmt.Errorf("topic %q lifecycle cleanup is pending", definition.Name)
	}
	if err := ValidateTargetCapacity(tm.cfg, tm.definitionsLocked(nil, ""), definition); err != nil {
		return err
	}
	if existing := tm.topics[definition.Name]; existing != nil {
		current := existing.Definition()
		if definition.LifecycleEpoch != current.LifecycleEpoch {
			return fmt.Errorf("topic %q lifecycle epoch change requires truncate materialization: current=%d requested=%d", definition.Name, current.LifecycleEpoch, definition.LifecycleEpoch)
		}
		if definition.Partitions < current.Partitions {
			return fmt.Errorf("cannot decrease partition count for topic '%s': %d -> %d", definition.Name, current.Partitions, definition.Partitions)
		}
		if err := existing.applyFullDefinition(definition, tm.hp, tm.persistDefinitionLocked); err != nil {
			return fmt.Errorf("update topic '%s': %w", definition.Name, err)
		}
		if current.Policy.EffectiveSnapshotRetention() != "state" && definition.Policy.EffectiveSnapshotRetention() == "state" {
			refreshHook = tm.snapshotRetentionHook
		}
		return nil
	}
	if err := tm.rejectOrphanedStorageLocked(definition.Name); err != nil {
		return err
	}
	created, err := newTopicWithDefinition(definition, tm.hp, tm.cfg, tm.StreamManager)
	if err != nil {
		return fmt.Errorf("failed to create topic '%s': %w", definition.Name, err)
	}
	created.SetTransactionDecisionResolver(tm.txnResolver)
	created.SetDistributedCompactionGate(tm.compactionGate)
	created.setRetentionTimeGate(tm.retentionTimeGate)
	if err := tm.persistDefinitionLocked(definition); err != nil {
		closePartiallyInitializedTopic(definition.Name, tm.hp, created.Partitions)
		return err
	}
	tm.topics[definition.Name] = created
	if definition.Policy.EffectiveSnapshotRetention() == "state" {
		refreshHook = tm.snapshotRetentionHook
	}
	return nil
}

// AlterTopicMinInSyncReplicas atomically updates or clears the durable topic
// override. A nil value clears the override and restores broker fallback.
func (tm *TopicManager) AlterTopicMinInSyncReplicas(name string, value *int, replicationFactor int) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	if replicationFactor < 1 {
		return fmt.Errorf("replication factor must be >= 1")
	}
	if value != nil {
		if *value < 1 || *value > replicationFactor {
			return fmt.Errorf("min_in_sync_replicas must be between 1 and replication factor %d", replicationFactor)
		}
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()
	existing := tm.topics[name]
	if existing == nil {
		return fmt.Errorf("%w: %s", ErrTopicNotFound, name)
	}
	definition, err := UpdateDefinitionMinInSyncReplicas(existing.Definition(), value)
	if err != nil {
		return err
	}
	return existing.applyFullDefinition(definition, tm.hp, tm.persistDefinitionLocked)
}
func (tm *TopicManager) GetTopic(name string) *Topic {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	if tm.deleting[name] {
		return nil
	}
	if _, pending := tm.pendingTruncations[name]; pending {
		return nil
	}
	return tm.topics[name]
}

// ExistingPartitionCount reports the partition count already known in memory or
// persisted by the storage provider without creating new partitions.
func (tm *TopicManager) ExistingPartitionCount(name string) (int, error) {
	tm.mu.RLock()
	if existing := tm.topics[name]; existing != nil {
		count := len(existing.Partitions)
		tm.mu.RUnlock()
		return count, nil
	}
	provider := tm.hp
	tm.mu.RUnlock()
	if discovery, ok := provider.(existingPartitionProvider); ok {
		return discovery.ExistingPartitionCount(name)
	}
	return 0, nil
}

func (tm *TopicManager) GetLastOffset(topicName string, partitionID int) uint64 {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	t := tm.topics[topicName]
	if t == nil {
		return 0
	}

	if partitionID < 0 || partitionID >= len(t.Partitions) {
		return 0
	}

	p := t.Partitions[partitionID]
	return p.dh.GetAbsoluteOffset()
}

func (tm *TopicManager) ReadTopicPartition(topicName string, partitionID int, offset uint64, max int) ([]types.Message, error) {
	t := tm.GetTopic(topicName)
	if t == nil {
		return nil, fmt.Errorf("topic '%s' does not exist", topicName)
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return nil, err
	}
	return p.ReadMessages(offset, max)
}

// ReadCommittedTopicPartition is the recovery-safe internal topic reader. It
// excludes replicated records that are durable locally but not yet committed.
func (tm *TopicManager) ReadCommittedTopicPartition(topicName string, partitionID int, offset uint64, max int) ([]types.Message, error) {
	t := tm.GetTopic(topicName)
	if t == nil {
		return nil, fmt.Errorf("topic '%s' does not exist", topicName)
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return nil, err
	}
	return p.ReadCommitted(offset, max)
}

// ReadCommittedConsumerMetadata recovers durable control records even when an
// unrelated open transaction precedes them. It remains bounded by replication
// commitment and filters unresolved transactional records, but does not stop at
// the last stable offset used for application consumers.
func (tm *TopicManager) ReadCommittedConsumerMetadata(topicName string, partitionID int, offset uint64, max int) ([]types.Message, error) {
	if topicName != config.ConsumerOffsetsTopicName {
		return nil, fmt.Errorf("consumer metadata recovery reader cannot read topic %q", topicName)
	}
	t := tm.GetTopic(topicName)
	if t == nil {
		return nil, fmt.Errorf("topic %q does not exist", topicName)
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return nil, err
	}
	return p.readCommittedMetadata(offset, max)
}

// EarliestTopicOffset returns the earliest retained logical offset without
// creating or mutating a topic. Consumer metadata recovery uses it only after
// the internal topic has been validated and opened.
func (tm *TopicManager) EarliestTopicOffset(topicName string, partitionID int) (uint64, error) {
	t := tm.GetTopic(topicName)
	if t == nil {
		return 0, fmt.Errorf("topic %q does not exist", topicName)
	}
	partition, err := t.GetPartition(partitionID)
	if err != nil {
		return 0, err
	}
	return partition.GetFirstOffset(), nil
}

// Async (acks=0)
func (tm *TopicManager) Publish(topicName string, msg *types.Message) error {
	t := tm.GetTopic(topicName)
	if t == nil {
		return fmt.Errorf("topic '%s' does not exist", topicName)
	}

	partition := t.GetPartitionForMessage(*msg)
	return tm.publishInternal(topicName, partition, msg, false, false)
}

func (tm *TopicManager) PublishToPartition(topicName string, partition int, msg *types.Message) error {
	return tm.publishInternal(topicName, partition, msg, false, false)
}

// Sync (acks=1)
func (tm *TopicManager) PublishWithAck(topicName string, msg *types.Message) error {
	t := tm.GetTopic(topicName)
	if t == nil {
		return fmt.Errorf("topic '%s' does not exist", topicName)
	}

	partition := t.GetPartitionForMessage(*msg)
	return tm.publishInternal(topicName, partition, msg, true, false)
}

func (tm *TopicManager) PublishToPartitionWithAck(topicName string, partition int, msg *types.Message) error {
	return tm.publishInternal(topicName, partition, msg, true, false)
}
func (tm *TopicManager) PublishToPartitionWithAckIdempotent(topicName string, partition int, msg *types.Message) error {
	return tm.publishInternal(topicName, partition, msg, true, true)
}

func (tm *TopicManager) processBatchMessages(topicName string, messages []types.Message, async bool) error {
	if len(messages) == 0 {
		return nil
	}

	t := tm.GetTopic(topicName)
	if t == nil {
		return fmt.Errorf("topic '%s' does not exist", topicName)
	}

	var partition int
	partitioned := make(map[int][]types.Message)
	skippedCount := 0

	for _, m := range messages {
		msg := m

		partition = t.GetPartitionForMessage(msg)
		if partition == -1 {
			util.Debug("tm: skipping message for topic '%s' (no valid partition found)", topicName)
			skippedCount++
			continue
		}

		partitioned[partition] = append(partitioned[partition], msg)
	}

	if len(partitioned) == 0 && skippedCount > 0 {
		return fmt.Errorf("failed to route any messages in batch for topic '%s' (all partitions returned -1)", topicName)
	}

	if err := tm.executeBatch(t, partitioned, async); err != nil {
		return err
	}

	return nil
}

func (tm *TopicManager) executeBatch(t *Topic, partitioned map[int][]types.Message, async bool) error {
	var wg sync.WaitGroup
	errCh := make(chan error, len(partitioned))

	t.mu.RLock()
	for idx, msgs := range partitioned {
		if idx < 0 || idx >= len(t.Partitions) {
			util.Error("tm: invalid partition index %d in batch", idx)
			continue
		}

		wg.Add(1)
		targetPartition := t.Partitions[idx]
		batch := msgs

		go func(p *Partition, msgs []types.Message) {
			defer wg.Done()
			var err error
			if async {
				err = p.EnqueueBatch(msgs)
			} else {
				err = p.EnqueueBatchSync(msgs)
			}
			if err != nil {
				util.Error("tm: execute batch partition %d Error: %v", p.id, err)
				errCh <- fmt.Errorf("partition %d: %w", p.id, err)
			}
		}(targetPartition, batch)
	}

	wg.Wait()
	t.mu.RUnlock()
	close(errCh)

	var lastErr error
	for err := range errCh {
		lastErr = err
		util.Error("Batch error: %v", err)
	}
	return lastErr
}

// Batch Sync (acks=1)
func (tm *TopicManager) PublishBatchSync(topicName string, messages []types.Message) error {
	return tm.processBatchMessages(topicName, messages, false)
}

// Batch Async (acks=0)
func (tm *TopicManager) PublishBatchAsync(topicName string, messages []types.Message) error {
	return tm.processBatchMessages(topicName, messages, true)
}

func (tm *TopicManager) publishInternal(topicName string, partition int, msg *types.Message, requireAck bool, forceIdempotent bool) error {
	util.Debug("Starting publish. Topic: %s, RequireAck: %v, ForceIdempotent: %v, ProducerID: %s, SeqNum: %d", topicName, requireAck, forceIdempotent, msg.ProducerID, msg.SeqNum)
	start := time.Now()

	t := tm.GetTopic(topicName)
	if t == nil {
		util.Warn("tm: topic '%s' does not exist", topicName)
		return fmt.Errorf("topic '%s' does not exist", topicName)
	}

	if forceIdempotent && !requireAck {
		return fmt.Errorf("forced idempotent publish requires acknowledgements")
	}

	if requireAck {
		if forceIdempotent {
			if err := t.PublishToPartitionSyncIdempotent(partition, *msg); err != nil {
				return fmt.Errorf("sync idempotent publish failed: %w", err)
			}
		} else if err := t.PublishToPartitionSync(partition, *msg); err != nil {
			return fmt.Errorf("sync publish failed: %w", err)
		}
	} else {
		if err := t.PublishToPartition(partition, *msg); err != nil {
			return fmt.Errorf("async publish failed: %w", err)
		}
	}

	elapsed := time.Since(start).Seconds()
	metrics.MessagesProcessed.Inc()
	metrics.LatencyHist.Observe(elapsed)
	return nil
}

func (tm *TopicManager) RegisterConsumerGroup(topicName, groupName string, consumerCount int) (*types.ConsumerGroup, error) {
	t := tm.GetTopic(topicName)
	if t == nil {
		util.Warn("tm: topic '%s' does not exist", topicName)
		return nil, fmt.Errorf("topic '%s' does not exist", topicName)
	}

	group := t.RegisterConsumerGroup(groupName, consumerCount)

	if tm.coordinator != nil {
		if err := tm.coordinator.RegisterGroup(topicName, groupName, len(t.Partitions)); err != nil {
			if deregErr := t.DeregisterConsumerGroup(groupName); deregErr != nil {
				util.Error("Failed to rollback consumer group '%s' on topic '%s': %v", groupName, topicName, deregErr)
			}
			return nil, fmt.Errorf("failed to register group '%s' with coordinator: %w", groupName, err)
		}

		assignments := tm.coordinator.GetAssignments(groupName)
		t.applyAssignments(groupName, assignments)
	}

	return group, nil
}

func (tm *TopicManager) Flush() {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	for _, t := range tm.topics {
		for _, p := range t.Partitions {
			if p.dh != nil {
				if f, ok := p.dh.(interface{ Flush() }); ok {
					f.Flush()
				}
			}
		}
	}
}

func (tm *TopicManager) Stop() {
	if tm == nil {
		return
	}
	tm.stopOnce.Do(func() {
		close(tm.stopCh)
		tm.mu.RLock()
		partitions := make([]*Partition, 0)
		for _, current := range tm.topics {
			partitions = append(partitions, current.Partitions...)
		}
		tm.mu.RUnlock()
		for _, partition := range partitions {
			partition.Close()
		}
	})
}

func (tm *TopicManager) DeleteTopic(name string) bool {
	deleted, err := tm.DeleteTopicDurable(name)
	if err != nil {
		util.Warn("Failed to durably delete topic %s: %v", name, err)
		return deleted
	}
	return deleted
}

// DeleteTopicDurable commits the metadata deletion before removing local data.
func (tm *TopicManager) DeleteTopicDurable(name string) (bool, error) {
	if name == config.ConsumerOffsetsTopicName {
		return false, fmt.Errorf("cannot delete broker-owned internal consumer metadata topic")
	}
	if err := ValidateName(name); err != nil {
		return false, fmt.Errorf("invalid topic name: %w", err)
	}

	tm.mu.Lock()
	current := tm.topics[name]
	if current == nil {
		tm.mu.Unlock()
		return false, nil
	}
	if tm.deleting[name] {
		tm.mu.Unlock()
		return false, fmt.Errorf("topic %q deletion is already in progress", name)
	}
	tm.deleting[name] = true
	deleteHook := tm.deleteHook
	tm.mu.Unlock()

	if deleteHook != nil {
		if err := deleteHook(name); err != nil {
			tm.mu.Lock()
			delete(tm.deleting, name)
			tm.mu.Unlock()
			return false, fmt.Errorf("close derived topic state %q: %w", name, err)
		}
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()
	defer delete(tm.deleting, name)
	current = tm.topics[name]
	if current == nil {
		return false, nil
	}
	if err := tm.persistRemovalLocked(name); err != nil {
		return false, err
	}

	delete(tm.topics, name)
	for _, partition := range current.Partitions {
		partition.Close()
	}
	if closer, ok := tm.hp.(topicHandlerCloser); ok {
		closer.CloseTopicHandlers(name)
	} else {
		for _, partition := range current.Partitions {
			if err := partition.dh.Close(); err != nil {
				util.Warn("Failed to close storage handler for deleted topic %s[%d]: %v", name, partition.ID(), err)
			}
		}
	}
	if err := tm.deleteTopicLogDirLocked(name); err != nil {
		return true, fmt.Errorf("clean topic storage %q: %w", name, err)
	}
	return true, nil
}

// CleanupTopicStorage retries the idempotent physical cleanup that follows a
// logically committed topic deletion. It is safe to call after the topic has
// already disappeared from the in-memory registry.
func (tm *TopicManager) CleanupTopicStorage(name string) error {
	if err := ValidateName(name); err != nil {
		return fmt.Errorf("invalid topic name: %w", err)
	}
	if tm == nil {
		return nil
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.topics[name] != nil {
		return fmt.Errorf("topic %q still has an active definition", name)
	}
	if closer, ok := tm.hp.(topicHandlerCloser); ok {
		closer.CloseTopicHandlers(name)
	}
	if err := tm.deleteTopicLogDirLocked(name); err != nil {
		return fmt.Errorf("clean topic storage %q: %w", name, err)
	}
	return nil
}
func (tm *TopicManager) deleteTopicLogDirLocked(name string) error {
	if tm.cfg == nil || strings.TrimSpace(tm.cfg.LogDir) == "" {
		return nil
	}

	root, err := filepath.Abs(tm.cfg.LogDir)
	if err != nil {
		return err
	}
	target, err := filepath.Abs(filepath.Join(tm.cfg.LogDir, name))
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("refusing to delete topic path outside log root: %s", target)
	}
	if remover, ok := tm.hp.(topicStorageRemover); ok {
		return remover.RemoveTopicStorage(target)
	}
	return os.RemoveAll(target)
}

func (tm *TopicManager) ListTopics() []string {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	names := make([]string, 0, len(tm.topics))
	for name := range tm.topics {
		names = append(names, name)
	}
	return names
}

func (tm *TopicManager) GetLogDir(topicName string, partitionID int) string {
	return filepath.Join(tm.cfg.LogDir, topicName, fmt.Sprintf("partition_%d", partitionID))
}

func (tm *TopicManager) EnsureDefaultGroups() {
	tm.mu.RLock()
	defer tm.mu.RUnlock()

	for name, t := range tm.topics {
		t.RegisterConsumerGroup("default-group", 1)
		util.Info("Registered default-group for topic '%s'", name)
	}
}
