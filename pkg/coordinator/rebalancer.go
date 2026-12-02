package coordinator

import (
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/cursus-io/cursus/util"
)

// RegisterGroup creates a consumer group or expands an inactive single-topic
// group to the topic's current partition count.
func (c *Coordinator) RegisterGroup(topicName, groupName string, partitionCount int) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	return c.registerGroup(topicName, groupName, partitionCount, publishLifecycle)
}

func (c *Coordinator) registerGroup(topicName, groupName string, partitionCount int, mode lifecycleWriteMode) error {
	if topicName == "" || groupName == "" {
		return fmt.Errorf("topic and group names must not be empty")
	}
	if partitionCount <= 0 {
		return fmt.Errorf("invalid partition count: %d", partitionCount)
	}

	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	now := time.Now()

	c.mu.Lock()
	if c.lifecyclePending[groupName] {
		c.mu.Unlock()
		return fmt.Errorf("group %q lifecycle update in progress", groupName)
	}
	importGeneration := c.stateImportGeneration
	existing := c.groups[groupName]
	if existing != nil {
		existing.mu.Lock()
		if existing.Cooperative != nil {
			existing.mu.Unlock()
			c.mu.Unlock()
			return errCooperativeProtocolRequired
		}
		if len(existing.Topics) > 0 || existing.TopicPattern != "" {
			existing.mu.Unlock()
			c.mu.Unlock()
			return fmt.Errorf("cannot register subscription group %q through single-topic registration", groupName)
		}
		if existing.TopicName != "" && existing.TopicName != topicName {
			existing.mu.Unlock()
			c.mu.Unlock()
			return fmt.Errorf("topic mismatch (existing: %s, requested: %s)", existing.TopicName, topicName)
		}
		current := len(existing.Partitions)
		if current > partitionCount || (current > 0 && current != partitionCount && mode == replayLifecycle) {
			existing.mu.Unlock()
			c.mu.Unlock()
			return fmt.Errorf("partition count mismatch (existing: %d, requested: %d)", current, partitionCount)
		}
		growing := current > 0 && partitionCount > current
		if growing {
			if err := c.validateGroupExpansionLocked(groupName, existing); err != nil {
				existing.mu.Unlock()
				c.mu.Unlock()
				return err
			}
		}
		if existing.Members == nil {
			existing.Members = make(map[string]*MemberMetadata)
		}
		if existing.Offsets == nil {
			existing.Offsets = make(map[string]map[int]uint64)
		}
		if existing.OffsetRevisions == nil {
			existing.OffsetRevisions = make(map[string]uint64)
		}
		if existing.RegistrationEpoch != 0 && !existing.RegistrationInferred && !growing {
			if existing.RegistrationEpoch > c.groupEpochs[groupName] {
				c.groupEpochs[groupName] = existing.RegistrationEpoch
			}
			existing.TopicName = topicName
			existing.LastActivity = now
			if len(existing.Partitions) == 0 {
				existing.Partitions = makePartitions(partitionCount)
			}
			existing.mu.Unlock()
			c.mu.Unlock()
			return nil
		}

		epoch := max(c.groupEpochs[groupName], existing.RegistrationEpoch) + 1
		if epoch == 0 {
			existing.mu.Unlock()
			c.mu.Unlock()
			return fmt.Errorf("group lifecycle epoch overflow")
		}
		initial := registrationInitialOffsets(existing)
		for _, snapshot := range initial {
			if !groupTopicMatches(topicName, snapshot.Topic) {
				existing.mu.Unlock()
				c.mu.Unlock()
				return fmt.Errorf("group %q has legacy offsets for mismatched topic %q", groupName, snapshot.Topic)
			}
		}
		if c.lifecyclePending == nil {
			c.lifecyclePending = make(map[string]bool)
		}
		c.lifecyclePending[groupName] = true
		existing.mu.Unlock()
		c.mu.Unlock()

		err := mode.write(func() error { return c.writeGroupRegistration(groupName, topicName, partitionCount, epoch, initial) })

		c.mu.Lock()
		if err != nil {
			if growing {
				// The registration may have committed before the acknowledgement
				// failed. Fence old-epoch commits until authoritative recovery.
				generation := c.BeginConsumerRestore()
				c.FinishConsumerRestore(generation, nil)
			} else {
				delete(c.lifecyclePending, groupName)
			}
			c.mu.Unlock()
			return fmt.Errorf("persist group registration: %w", err)
		}
		delete(c.lifecyclePending, groupName)
		if c.stateImportGeneration != importGeneration || c.groups[groupName] != existing {
			c.mu.Unlock()
			return fmt.Errorf("group %q changed during durable registration", groupName)
		}
		existing.mu.Lock()
		existing.RegistrationEpoch = epoch
		existing.RegistrationInferred = false
		existing.TopicName = topicName
		existing.Topics = nil
		existing.TopicPattern = ""
		existing.TopicPartitions = nil
		existing.LastActivity = now
		if growing {
			existing.Generation = 0
			existing.LastRebalance = time.Time{}
			existing.offsetWriteRevisions = nil
			existing.ReservationRevision = 0
			existing.ReservationDecisions = nil
		}
		if current == 0 || growing {
			existing.Partitions = makePartitions(partitionCount)
		}
		existing.mu.Unlock()
		c.groupEpochs[groupName] = epoch
		c.mu.Unlock()
		return nil
	}

	epoch := c.groupEpochs[groupName] + 1
	if epoch == 0 {
		c.mu.Unlock()
		return fmt.Errorf("group lifecycle epoch overflow")
	}
	group := &GroupMetadata{
		TopicName:         topicName,
		Members:           make(map[string]*MemberMetadata),
		Partitions:        makePartitions(partitionCount),
		Offsets:           make(map[string]map[int]uint64),
		LastActivity:      now,
		RegistrationEpoch: epoch,
		OffsetRevisions:   make(map[string]uint64),
	}
	if c.lifecyclePending == nil {
		c.lifecyclePending = make(map[string]bool)
	}
	c.lifecyclePending[groupName] = true
	c.mu.Unlock()

	err := mode.write(func() error { return c.writeGroupRegistration(groupName, topicName, partitionCount, epoch, nil) })

	c.mu.Lock()
	delete(c.lifecyclePending, groupName)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("persist group registration: %w", err)
	}
	if c.stateImportGeneration != importGeneration || c.groups[groupName] != nil {
		c.mu.Unlock()
		return fmt.Errorf("group %q changed during durable registration", groupName)
	}
	c.groups[groupName] = group
	c.groupEpochs[groupName] = epoch
	c.mu.Unlock()

	if mode == publishLifecycle {
		c.updateOffsetPartitionCount()
	}
	util.Info("🆕 Group '%s' registered for topic '%s' (%d partitions)", groupName, topicName, partitionCount)
	return nil
}

// validateGroupExpansionLocked requires c.mu and group.mu. A new registration
// epoch may only supersede a fully materialized committed position.
func (c *Coordinator) validateGroupExpansionLocked(groupName string, group *GroupMetadata) error {
	if len(group.Members) > 0 || len(group.OffsetReservations) > 0 {
		return fmt.Errorf("cannot expand group %q with active members or pending transaction offset reservations", groupName)
	}
	if !c.authoritativeOffsetWritesEnabled() {
		return fmt.Errorf("cannot expand group %q without a durable consumer metadata writer", groupName)
	}
	if c.transactionalOffsets != nil {
		for _, partition := range group.Partitions {
			committed, visible := c.transactionalOffsets.CommittedOffset(groupName, group.TopicName, partition, group.RegistrationEpoch)
			current, stored := group.getOffsetSafe(group.TopicName, partition)
			if visible && (!stored || committed > current) {
				return fmt.Errorf("cannot expand group %q with committed offsets awaiting materialization", groupName)
			}
		}
	}
	return nil
}

// RegisterGroupSubscription durably registers a multi-topic or pattern-backed
// group. The supplied topics are the concrete expansion used for assignment.
func (c *Coordinator) RegisterGroupSubscription(groupName string, topics []string, pattern string, partitionCounts map[string]int) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	return c.registerGroupSubscription(groupName, topics, pattern, partitionCounts, publishLifecycle)
}

func (c *Coordinator) registerGroupSubscription(groupName string, topics []string, pattern string, partitionCounts map[string]int, mode lifecycleWriteMode) error {
	canonicalTopics, topicPartitions, err := canonicalSubscription(topics, pattern, partitionCounts)
	if err != nil {
		return err
	}

	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	c.mu.Lock()
	importGeneration := c.stateImportGeneration
	existing := c.groups[groupName]
	if existing != nil {
		if !sameSubscription(existing, canonicalTopics, pattern, topicPartitions) {
			c.mu.Unlock()
			return fmt.Errorf("subscription mismatch for group %q", groupName)
		}
		if existing.Cooperative != nil {
			c.mu.Unlock()
			return errCooperativeProtocolRequired
		}
		if existing.RegistrationEpoch != 0 && !existing.RegistrationInferred {
			c.mu.Unlock()
			return nil
		}
	}
	epoch := c.groupEpochs[groupName] + 1
	if epoch == 0 {
		c.mu.Unlock()
		return fmt.Errorf("group lifecycle epoch overflow")
	}
	initial := []TopicOffsetSnapshot(nil)
	if existing != nil {
		initial = registrationInitialOffsets(existing)
	}
	if c.lifecyclePending == nil {
		c.lifecyclePending = make(map[string]bool)
	}
	c.lifecyclePending[groupName] = true
	c.mu.Unlock()

	err = mode.write(func() error {
		return c.writeGroupSubscriptionRegistration(groupName, canonicalTopics, pattern, partitionCounts, epoch, initial)
	})

	c.mu.Lock()
	delete(c.lifecyclePending, groupName)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("persist group subscription: %w", err)
	}
	if c.stateImportGeneration != importGeneration || c.groups[groupName] != existing {
		c.mu.Unlock()
		return fmt.Errorf("group %q changed during durable subscription registration", groupName)
	}
	if existing == nil {
		existing = &GroupMetadata{
			Members:         make(map[string]*MemberMetadata),
			Offsets:         make(map[string]map[int]uint64),
			OffsetRevisions: make(map[string]uint64),
		}
		c.groups[groupName] = existing
	}
	existing.TopicName = subscriptionDisplayName(canonicalTopics, pattern)
	existing.Topics = append([]string(nil), canonicalTopics...)
	existing.TopicPattern = pattern
	existing.TopicPartitions = append([]TopicPartition(nil), topicPartitions...)
	existing.RegistrationEpoch = epoch
	existing.RegistrationInferred = false
	existing.LastActivity = time.Now()
	c.groupEpochs[groupName] = epoch
	c.mu.Unlock()
	if mode == publishLifecycle {
		c.updateOffsetPartitionCount()
	}
	return nil
}

func canonicalSubscription(topics []string, pattern string, partitionCounts map[string]int) ([]string, []TopicPartition, error) {
	if len(topics) == 0 {
		return nil, nil, fmt.Errorf("subscription must resolve at least one topic")
	}
	canonical := append([]string(nil), topics...)
	sort.Strings(canonical)
	unique := canonical[:0]
	for _, topicName := range canonical {
		if topicName == "" {
			return nil, nil, fmt.Errorf("subscription contains empty topic")
		}
		if len(unique) > 0 && unique[len(unique)-1] == topicName {
			return nil, nil, fmt.Errorf("duplicate subscription topic %q", topicName)
		}
		unique = append(unique, topicName)
	}
	partitions := make([]TopicPartition, 0)
	for _, topicName := range unique {
		count := partitionCounts[topicName]
		if count <= 0 {
			return nil, nil, fmt.Errorf("invalid partition count for topic %q", topicName)
		}
		for partition := 0; partition < count; partition++ {
			partitions = append(partitions, TopicPartition{Topic: topicName, Partition: partition})
		}
	}
	return append([]string(nil), unique...), partitions, nil
}

func sameSubscription(group *GroupMetadata, topics []string, pattern string, partitions []TopicPartition) bool {
	return group != nil && slices.Equal(group.Topics, topics) && group.TopicPattern == pattern && slices.Equal(group.TopicPartitions, partitions)
}

func subscriptionDisplayName(topics []string, pattern string) string {
	if pattern != "" {
		return pattern
	}
	if len(topics) == 1 {
		return topics[0]
	}
	return ""
}

func makePartitions(partitionCount int) []int {
	partitions := make([]int, partitionCount)
	for partition := range partitions {
		partitions[partition] = partition
	}
	return partitions
}

// DeleteGroup persists a lifecycle tombstone before removing in-memory state.
// Repeated deletion of an already deleted group is idempotent.
func (c *Coordinator) DeleteGroup(groupName string) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	return c.deleteGroup(groupName)
}

func (c *Coordinator) deleteGroup(groupName string) error {
	if groupName == "" {
		return fmt.Errorf("group name must not be empty")
	}

	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	return c.deleteGroupLocked(groupName, "")
}

// deleteGroupLocked requires lifecycleMu. A nonempty topicName additionally
// constrains deletion to a group whose state is confined to that topic.
func (c *Coordinator) deleteGroupLocked(groupName, topicName string) error {
	return c.deleteGroupWithFenceLocked(groupName, topicName, nil)
}

func (c *Coordinator) deleteGroupWithFenceLocked(groupName, topicName string, expected *GroupMetadata) error {
	c.mu.Lock()
	group := c.groups[groupName]
	if expected != nil && group != expected {
		c.mu.Unlock()
		return fmt.Errorf("group %q changed before durable deletion", groupName)
	}
	if group == nil {
		c.mu.Unlock()
		return nil
	}
	group.mu.Lock()
	if topicName != "" {
		reference, found := topicGroupReferenceLocked(groupName, group, topicName)
		if !found {
			group.mu.Unlock()
			c.mu.Unlock()
			return fmt.Errorf("consumer group %q no longer references topic %q", groupName, topicName)
		}
		if err := reference.validateCleanup(topicName); err != nil {
			group.mu.Unlock()
			c.mu.Unlock()
			return err
		}
	}
	if len(group.Members) != 0 {
		group.mu.Unlock()
		c.mu.Unlock()
		return fmt.Errorf("cannot delete group %q with active members", groupName)
	}
	if len(group.OffsetReservations) != 0 {
		group.mu.Unlock()
		c.mu.Unlock()
		return fmt.Errorf("cannot delete group %q with pending transaction offset reservations", groupName)
	}
	epoch := c.groupEpochs[groupName]
	if group.RegistrationEpoch > epoch {
		epoch = group.RegistrationEpoch
	}
	epoch++
	if epoch == 0 {
		group.mu.Unlock()
		c.mu.Unlock()
		return fmt.Errorf("group lifecycle epoch overflow")
	}
	registrationTopic := group.TopicName
	if c.lifecyclePending == nil {
		c.lifecyclePending = make(map[string]bool)
	}
	c.lifecyclePending[groupName] = true
	group.mu.Unlock()
	c.mu.Unlock()

	err := c.writeGroupTombstone(groupName, registrationTopic, epoch)

	c.mu.Lock()
	delete(c.lifecyclePending, groupName)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("persist group tombstone: %w", err)
	}
	if c.groups[groupName] != group {
		c.mu.Unlock()
		return fmt.Errorf("group %q changed during durable deletion", groupName)
	}
	delete(c.groups, groupName)
	c.groupEpochs[groupName] = epoch
	delete(c.ownershipSince, groupName)
	c.mu.Unlock()
	c.updateOffsetPartitionCount()
	return nil
}

// AddConsumer registers a new consumer in the group and triggers a rebalance.
func (c *Coordinator) AddConsumer(groupName, consumerID string) ([]int, error) {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return nil, err
	}
	defer release()
	return c.addConsumer(groupName, consumerID, publishLifecycle)
}

func (c *Coordinator) addConsumer(groupName, consumerID string, mode lifecycleWriteMode) ([]int, error) {
	return c.addConsumerResult(groupName, consumerID, mode, nil)
}

func (c *Coordinator) addConsumerResult(groupName, consumerID string, mode lifecycleWriteMode, result *ConsumerJoinResult) ([]int, error) {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	c.mu.Lock()
	if c.lifecyclePending[groupName] {
		c.mu.Unlock()
		return nil, fmt.Errorf("group lifecycle update in progress")
	}
	group := c.groups[groupName]
	if group == nil {
		c.mu.Unlock()
		return nil, fmt.Errorf("group not found")
	}
	if group.RegistrationInferred {
		c.mu.Unlock()
		return nil, fmt.Errorf("group requires durable registration")
	}
	if group.Cooperative != nil {
		c.mu.Unlock()
		return nil, errCooperativeProtocolRequired
	}

	now := time.Now()
	candidate := cloneGroupLifecycle(group)
	member := candidate.Members[consumerID]
	if member == nil || mode == replayLifecycle {
		member = &MemberMetadata{ID: consumerID}
		candidate.Members[consumerID] = member
	}
	// A rejoin still fences the previous generation, but its valid assignment
	// is useful input to the sticky assignor.
	member.LastHeartbeat = now
	candidate.Generation++

	mode.rebalance(candidate)
	assignments := append([]int(nil), candidate.Members[consumerID].Assignments...)
	gen := candidate.Generation
	c.lifecyclePending[groupName] = true
	c.mu.Unlock()

	err := mode.write(func() error { return c.writeGroupLifecycleSnapshot(groupName, group.RegistrationEpoch, candidate) })

	c.mu.Lock()
	delete(c.lifecyclePending, groupName)
	if err != nil {
		c.mu.Unlock()
		return nil, fmt.Errorf("persist group lifecycle: %w", err)
	}
	if c.groups[groupName] != group {
		c.mu.Unlock()
		return nil, fmt.Errorf("group %q changed during durable lifecycle update", groupName)
	}
	applyGroupLifecycle(group, candidate)
	if result != nil {
		*result = ConsumerJoinResult{Generation: gen, Assignments: assignments,
			TopicAssignments: append([]TopicPartition(nil), candidate.Members[consumerID].TopicAssignments...)}
	}
	c.mu.Unlock()

	util.Info("✅ Consumer '%s' joined (Generation: %d, Assignments: %v)", consumerID, gen, assignments)
	return assignments, nil
}

// RemoveConsumer unregisters a consumer and triggers a rebalance.
func (c *Coordinator) RemoveConsumer(groupName, consumerID string) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	c.mu.Lock()
	group := c.groups[groupName]
	if group == nil {
		c.mu.Unlock()
		return fmt.Errorf("group not found")
	}
	if _, exists := group.Members[consumerID]; !exists {
		c.mu.Unlock()
		return fmt.Errorf("ERROR: member_not_found member=%s group=%s", consumerID, groupName)
	}
	if group.Cooperative != nil {
		c.mu.Unlock()
		return errCooperativeProtocolRequired
	}
	candidate := cloneGroupLifecycle(group)
	delete(candidate.Members, consumerID)
	candidate.Generation++
	rebalanceGroup(candidate)
	c.lifecyclePending[groupName] = true
	memberCount, generation := len(candidate.Members), candidate.Generation
	c.mu.Unlock()
	if err := c.persistAndApplyLifecycle(groupName, group, candidate, publishLifecycle); err != nil {
		return err
	}

	c.updateOffsetPartitionCount()
	util.Info("Consumer '%s' left group '%s' (generation=%d remaining=%d)", consumerID, groupName, generation, memberCount)
	return nil
}

// RemoveConsumerForGeneration prevents a stale session from removing a current
// group member after ownership has moved to a newer generation.
func (c *Coordinator) RemoveConsumerForGeneration(groupName, consumerID string, generation int) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	return c.removeConsumerForGeneration(groupName, consumerID, generation, publishLifecycle)
}

func (c *Coordinator) removeConsumerForGeneration(groupName, consumerID string, generation int, mode lifecycleWriteMode) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	c.mu.Lock()
	if errResp := c.validateMemberGenerationLocked(groupName, consumerID, generation); errResp != "" {
		c.mu.Unlock()
		return fmt.Errorf("%s", errResp)
	}
	group := c.groups[groupName]
	candidate := cloneGroupLifecycle(group)
	delete(candidate.Members, consumerID)
	candidate.Generation++
	mode.rebalance(candidate)
	c.lifecyclePending[groupName] = true
	memberCount, newGeneration := len(candidate.Members), candidate.Generation
	c.mu.Unlock()
	if err := c.persistAndApplyLifecycle(groupName, group, candidate, mode); err != nil {
		return err
	}

	if mode == publishLifecycle {
		c.updateOffsetPartitionCount()
	}
	util.Info("Consumer '%s' left group '%s' (generation=%d remaining=%d)", consumerID, groupName, newGeneration, memberCount)
	return nil
}

// ExpireConsumers removes all members that crossed the same timeout boundary in
// one generation change. expectedGeneration makes metadata-log replay and retries
// harmless after a concurrent membership change.
func (c *Coordinator) ExpireConsumers(groupName string, expectedGeneration int, consumerIDs []string) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	return c.expireConsumers(groupName, expectedGeneration, consumerIDs, publishLifecycle)
}

func (c *Coordinator) expireConsumers(groupName string, expectedGeneration int, consumerIDs []string, mode lifecycleWriteMode) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	c.mu.Lock()

	group := c.groups[groupName]
	if group == nil {
		c.mu.Unlock()
		return fmt.Errorf("ERROR: group_not_found group=%s", groupName)
	}
	if group.Generation != expectedGeneration {
		c.mu.Unlock()
		return fmt.Errorf("ERROR: GEN_MISMATCH current=%d requested=%d group=%s", group.Generation, expectedGeneration, groupName)
	}
	if group.Cooperative != nil {
		c.mu.Unlock()
		return errCooperativeProtocolRequired
	}

	candidate := cloneGroupLifecycle(group)
	removed := 0
	for _, consumerID := range consumerIDs {
		if _, exists := candidate.Members[consumerID]; exists {
			delete(candidate.Members, consumerID)
			removed++
		}
	}
	if removed == 0 {
		c.mu.Unlock()
		return nil
	}
	candidate.Generation++
	mode.rebalance(candidate)
	c.lifecyclePending[groupName] = true
	c.mu.Unlock()
	return c.persistAndApplyLifecycle(groupName, group, candidate, mode)
}

func (c *Coordinator) persistAndApplyLifecycle(groupName string, group, candidate *GroupMetadata, mode lifecycleWriteMode) error {
	err := mode.write(func() error { return c.writeGroupLifecycleSnapshot(groupName, group.RegistrationEpoch, candidate) })
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.lifecyclePending, groupName)
	delete(c.cooperativePending, groupName)
	if err != nil {
		if candidate.Cooperative != nil {
			c.lifecyclePending[groupName] = true
			generation := c.BeginConsumerRestore()
			c.FinishConsumerRestore(generation, nil)
		}
		return fmt.Errorf("persist group lifecycle: %w", err)
	}
	if c.groups[groupName] != group {
		return fmt.Errorf("group %q changed during durable lifecycle update", groupName)
	}
	preserveCooperativeHeartbeatClocks(group, candidate)
	applyGroupLifecycle(group, candidate)
	return nil
}

// preserveCooperativeHeartbeatClocks carries only newer volatile liveness into
// a successfully persisted candidate. Registration/session changes never inherit
// the old session's clock, and this does not modify the persisted assignment.
func preserveCooperativeHeartbeatClocks(group, candidate *GroupMetadata) {
	if group.Cooperative == nil || candidate.Cooperative == nil || group.RegistrationEpoch != candidate.RegistrationEpoch {
		return
	}
	sessions := make(map[string]uint64, len(group.Cooperative.Members))
	for _, member := range group.Cooperative.Members {
		sessions[member.ID] = member.Session
	}
	for _, member := range candidate.Cooperative.Members {
		if member.Session == 0 || sessions[member.ID] != member.Session {
			continue
		}
		previous, next := group.Members[member.ID], candidate.Members[member.ID]
		if previous != nil && next != nil && previous.LastHeartbeat.After(next.LastHeartbeat) {
			next.LastHeartbeat = previous.LastHeartbeat
			if next.LastHeartbeat.After(candidate.LastActivity) {
				candidate.LastActivity = next.LastHeartbeat
			}
		}
	}
}

func cloneGroupLifecycle(group *GroupMetadata) *GroupMetadata {
	candidate := &GroupMetadata{
		TopicName: group.TopicName, Topics: append([]string(nil), group.Topics...), TopicPattern: group.TopicPattern,
		TopicPartitions: append([]TopicPartition(nil), group.TopicPartitions...), Generation: group.Generation,
		Members: make(map[string]*MemberMetadata, len(group.Members)), Partitions: append([]int(nil), group.Partitions...),
		LastActivity: group.LastActivity, LastRebalance: group.LastRebalance, RegistrationEpoch: group.RegistrationEpoch, RegistrationInferred: group.RegistrationInferred,
		Cooperative: group.Cooperative.Clone(),
	}
	for id, member := range group.Members {
		candidate.Members[id] = &MemberMetadata{ID: member.ID, LastHeartbeat: member.LastHeartbeat, Assignments: append([]int(nil), member.Assignments...), TopicAssignments: append([]TopicPartition(nil), member.TopicAssignments...)}
	}
	return candidate
}

func applyGroupLifecycle(group, candidate *GroupMetadata) {
	group.Generation = candidate.Generation
	group.Members = candidate.Members
	group.LastActivity = candidate.LastActivity
	group.LastRebalance = candidate.LastRebalance
	// Standalone administrative commits may retain only group.mu after selecting
	// the group; publish ownership under that lock as well as the caller's c.mu.
	if group.Cooperative != nil || candidate.Cooperative != nil {
		group.mu.Lock()
		group.Partitions = candidate.Partitions
		group.Cooperative = candidate.Cooperative.Clone()
		group.mu.Unlock()
	}
}

//nolint:unused // Lifecycle mutations use durable snapshot transitions instead.
func (c *Coordinator) removeConsumerLocked(groupName, consumerID string) (int, int, error) {
	group := c.groups[groupName]
	if group == nil {
		return 0, 0, fmt.Errorf("group not found")
	}
	if _, exists := group.Members[consumerID]; !exists {
		return len(group.Members), group.Generation, fmt.Errorf("ERROR: member_not_found member=%s group=%s", consumerID, groupName)
	}
	delete(group.Members, consumerID)
	group.Generation++
	c.rebalanceRange(groupName)
	return len(group.Members), group.Generation, nil
}

// Rebalance forces a rebalance for a consumer group.
func (c *Coordinator) Rebalance(groupName string) {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return
	}
	defer release()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.rebalanceRange(groupName)
}

// rebalanceRange retains the historical entry point for explicit rebalances.
// Assignment is sticky; membership changes still fence the entire generation.
func (c *Coordinator) rebalanceRange(groupName string) {
	group := c.groups[groupName]
	if group == nil {
		util.Error("❌ Cannot rebalance: group '%s' not found", groupName)
		return
	}
	rebalanceGroup(group)
}

func rebalanceGroup(group *GroupMetadata) {
	if group == nil || group.Cooperative != nil {
		return
	}

	members := make([]string, 0, len(group.Members))
	for id := range group.Members {
		members = append(members, id)
	}
	sort.Strings(members)
	now := time.Now()
	group.LastActivity = now
	group.LastRebalance = now

	if len(members) == 0 {
		util.Warn("⚠️ No active members, skipping rebalance")
		return
	}

	if len(group.TopicPartitions) > 0 || len(group.Topics) > 0 || group.TopicPattern != "" {
		rebalanceTopicPartitions(group, members)
		group.LastRebalance = time.Now()
		return
	}

	partitions := slices.Clone(group.Partitions)
	slices.Sort(partitions)
	previous := make(map[string][]int, len(members))
	for _, id := range members {
		previous[id] = group.Members[id].Assignments
	}
	assignments := stickyAssignments(slices.Compact(partitions), members, previous)
	for _, id := range members {
		group.Members[id].Assignments = assignments[id]
		group.Members[id].TopicAssignments = nil
		util.Info("📋 Assigned %v to %s", assignments[id], id)
	}
}

func rebalanceTopicPartitions(group *GroupMetadata, members []string) {
	partitions := slices.Clone(group.TopicPartitions)
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic != partitions[j].Topic {
			return partitions[i].Topic < partitions[j].Topic
		}
		return partitions[i].Partition < partitions[j].Partition
	})
	previous := make(map[string][]TopicPartition, len(members))
	for _, id := range members {
		previous[id] = group.Members[id].TopicAssignments
	}
	assignments := stickyAssignments(slices.Compact(partitions), members, previous)
	for _, id := range members {
		member := group.Members[id]
		member.Assignments = nil
		member.TopicAssignments = assignments[id]
	}
}
