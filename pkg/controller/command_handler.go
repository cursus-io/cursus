package controller

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/cursus-io/cursus/util"
)

// handleCreate processes CREATE command
func (ch *CommandHandler) handleCreate(cmd string, ctx ...*ClientContext) string {
	requestCtx := firstClientContext(ctx).RequestContext()
	args := parseKeyValueArgs(cmd[7:])
	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic expected=\"CREATE topic=<name> [partitions=<N>]\""
	}

	if err := topic.ValidateName(topicName); err != nil {
		return fmt.Sprintf("ERROR: invalid_topic_name topic=%q reason=%q", topicName, err.Error())
	}

	patch, patchErr := parseTopicDefinitionPatch(args)
	if patchErr != "" {
		return patchErr
	}
	defaults := topic.DefaultDefinition(topicName, ch.Config)
	validationReplicationFactor := defaults.ReplicationFactor
	if patch.ReplicationFactor != nil {
		validationReplicationFactor = *patch.ReplicationFactor
	}
	if existing := ch.TopicManager.GetTopic(topicName); existing != nil {
		validationReplicationFactor = ch.topicReplicationFactor(topicName)
	} else if !ch.isDistributed() {
		validationReplicationFactor = 1
	}
	if patch.MinInSyncReplicas != nil && *patch.MinInSyncReplicas > validationReplicationFactor {
		return fmt.Sprintf("ERROR: invalid_min_in_sync_replicas value=%d replication_factor=%d", *patch.MinInSyncReplicas, validationReplicationFactor)
	}

	tm := ch.TopicManager
	if ch.isDistributed() {
		if resp, forwarded, _ := ch.isLeaderAndForwardContext(requestCtx, cmd); forwarded {
			return resp
		}

		var current *topic.Definition
		if fsmRef := ch.Cluster.RaftManager.GetFSM(); fsmRef != nil {
			if fsmRef.SupportsTruncateReceipts() {
				defaults.InstanceID = rand.Text()
			}
			if definition, found := fsmRef.GetTopicDefinition(topicName); found {
				current = &definition
			}
		}
		if current == nil {
			// Runtime references are deliberately checked at the submission
			// boundary, not inside the Raft FSM. Applying an old TOPIC entry during
			// restart must not depend on group/transaction state restored later.
			if err := ch.ensureTopicRecreationIsClean(topicName); err != nil {
				return formatCreateTopicError(topicName, err)
			}
		}
		payload, payloadErr := distributedTopicCommandPayload(defaults, patch, current)
		if payloadErr != nil {
			return formatCreateTopicError(topicName, payloadErr)
		}
		base := defaults
		if current != nil {
			base = *current
		}
		target, targetErr := topic.MergeDefinitionPatch(base, patch, current != nil)
		if targetErr != nil {
			return formatCreateTopicError(topicName, targetErr)
		}
		definitions := tm.ExportDefinitions()
		if fsmRef := ch.Cluster.RaftManager.GetFSM(); fsmRef != nil {
			definitions = fsmRef.GetTopicDefinitions()
		}
		if err := topic.ValidateTargetCapacity(ch.Config, definitions, target); err != nil {
			return formatCreateTopicError(topicName, err)
		}
		_, err := ch.applyAndWaitContext(requestCtx, "TOPIC", payload)
		if err != nil {
			return formatCreateTopicError(topicName, err)
		}
	} else {
		if tm.GetTopic(topicName) == nil {
			if err := ch.ensureTopicRecreationIsClean(topicName); err != nil {
				return formatCreateTopicError(topicName, err)
			}
		}
		defaults.InstanceID = rand.Text()
		if _, err := tm.CreateTopicWithPatch(defaults, patch); err != nil {
			return formatCreateTopicError(topicName, err)
		}
	}

	t := tm.GetTopic(topicName)
	if t == nil {
		return fmt.Sprintf("ERROR: topic_create_missing topic=%s", topicName)
	}

	// Distributed groups are created by their coordinator after the durable
	// __consumer_offsets topology is ready. The standalone convenience group
	// must not publish during controller-topic materialization.
	if ch.Coordinator != nil && !ch.isDistributed() {
		err := ch.Coordinator.RegisterGroup(topicName, implicitDefaultGroupName(topicName), len(t.Partitions))
		if err != nil {
			util.Warn("Failed to register default group with coordinator: %v", err)
		}
	}
	definition := t.Definition()
	if ch.ESHandler != nil && definition.Policy.EffectiveSnapshotRetention() == "state" {
		if err := ch.ESHandler.RefreshSnapshotRetention(topicName); err != nil {
			util.Warn("Snapshot retention disabled until catalog refresh: %v", err)
		}
	}
	return formatTopicDefinitionResponse(definition) + " " + ch.topicMinISRMetadata(definition.Policy) + fmt.Sprintf(" aggregate_replay=%t instance_id=%s snapshot_retention=%s", definition.Policy.AggregateReplay, definition.InstanceID, definition.Policy.EffectiveSnapshotRetention())
}

// handleDelete processes DELETE command
func (ch *CommandHandler) handleDelete(cmd string, ctx ...*ClientContext) string {
	requestCtx := firstClientContext(ctx).RequestContext()
	args := parseKeyValueArgs(cmd[7:])
	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic expected=\"DELETE topic=<name>\""
	}

	if err := topic.ValidateName(topicName); err != nil {
		return fmt.Sprintf("ERROR: invalid_topic_name topic=%q reason=%q", topicName, err.Error())
	}
	if topicName == config.ConsumerOffsetsTopicName {
		return fmt.Sprintf("ERROR: internal_topic_delete_forbidden topic=%s", topicName)
	}
	ifExists := false
	if value, present := args["if_exists"]; present {
		parsed, valid := parseCreateBool(value)
		if !valid {
			return fmt.Sprintf("ERROR: invalid_if_exists value=%q", value)
		}
		ifExists = parsed
	}

	if ch.isDistributed() {
		if resp, forwarded, _ := ch.isLeaderAndForwardContext(requestCtx, cmd); forwarded {
			return resp
		}
		if _, err := ch.prepareTopicDependencies(topicName); err != nil {
			if errors.Is(err, topic.ErrTopicDeleteBlocked) {
				return fmt.Sprintf("ERROR: topic_delete_blocked topic=%s reason=%q", topicName, err.Error())
			}
			return fmt.Sprintf("ERROR: delete_topic_failed topic=%s reason=%q", topicName, err.Error())
		}

		payload := map[string]interface{}{
			"topic":     topicName,
			"if_exists": ifExists,
		}
		result, err := ch.applyAndWaitContext(requestCtx, "TOPIC_DELETE", payload)
		if err != nil {
			if errors.Is(err, topic.ErrTopicNotFound) {
				return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
			}
			if errors.Is(err, topic.ErrTopicDeleteBlocked) {
				return fmt.Sprintf("ERROR: topic_delete_blocked topic=%s reason=%q", topicName, err.Error())
			}
			return fmt.Sprintf("ERROR: delete_topic_failed reason=%q", err.Error())
		}
		ch.closeEventSourcingTopic(topicName)
		deleted := true
		cleanupPending := false
		if deleteResult, ok := result.(topic.DeleteResult); ok {
			deleted = deleteResult.Deleted
			cleanupPending = deleteResult.CleanupPending
		}
		if cleanupPending {
			return fmt.Sprintf("OK topic=%s deleted=%t cleanup_pending=true", topicName, deleted)
		}
		return fmt.Sprintf("OK topic=%s deleted=%t", topicName, deleted)
	}

	exists := ch.TopicManager.GetTopic(topicName) != nil
	if !exists && !ifExists {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}
	transactionState, err := ch.prepareTopicDependencies(topicName)
	if err != nil {
		if errors.Is(err, topic.ErrTopicDeleteBlocked) {
			return fmt.Sprintf("ERROR: topic_delete_blocked topic=%s reason=%q", topicName, err.Error())
		}
		return fmt.Sprintf("ERROR: delete_topic_failed topic=%s reason=%q", topicName, err.Error())
	}
	if !exists {
		if err := ch.applyStandaloneTopicDependencyCleanup(topicName, transactionState); err != nil {
			util.Warn("Topic %s is absent with pending dependency cleanup: %v", topicName, err)
			return fmt.Sprintf("OK topic=%s deleted=false cleanup_pending=true", topicName)
		}
		return fmt.Sprintf("OK topic=%s deleted=false", topicName)
	}
	deleted, deleteErr := ch.TopicManager.DeleteTopicDurable(topicName)
	if deleteErr != nil && !deleted {
		return fmt.Sprintf("ERROR: delete_topic_failed topic=%s reason=%q", topicName, deleteErr.Error())
	}
	if !deleted {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}
	cleanupErr := ch.applyStandaloneTopicDependencyCleanup(topicName, transactionState)
	if deleteErr != nil || cleanupErr != nil {
		util.Warn("Topic %s was logically deleted with pending cleanup: storage=%v dependencies=%v", topicName, deleteErr, cleanupErr)
		return fmt.Sprintf("OK topic=%s deleted=true cleanup_pending=true", topicName)
	}
	return fmt.Sprintf("OK topic=%s deleted=true", topicName)
}

// handleTruncate resets topic data while retaining its definition. The
// required expected_revision is an optimistic guard and is consumed exactly
// once by the lifecycle epoch transition.
func (ch *CommandHandler) handleTruncate(cmd string, ctx ...*ClientContext) string {
	requestCtx := firstClientContext(ctx).RequestContext()
	input := decodeCommandInput(cmd)
	args := input.Args
	instance := ""
	if input.Name == "TRUNCATE_INSTANCE" {
		instance = args["expected_instance"]
		if !topic.ValidInstanceID(instance) {
			return "ERROR: invalid_expected_instance command=TRUNCATE_INSTANCE"
		}
	}
	topicName := args["topic"]
	if topicName == "" {
		return "ERROR: missing_topic expected=\"TRUNCATE topic=<name> expected_revision=<N>\""
	}
	if err := topic.ValidateName(topicName); err != nil {
		return fmt.Sprintf("ERROR: invalid_topic_name topic=%q reason=%q", topicName, err.Error())
	}
	if topicName == config.ConsumerOffsetsTopicName {
		return fmt.Sprintf("ERROR: internal_topic_truncate_forbidden topic=%s", topicName)
	}
	expectedValue := args["expected_revision"]
	if expectedValue == "" {
		return "ERROR: missing_expected_revision command=TRUNCATE"
	}
	expectedRevision, err := strconv.ParseUint(expectedValue, 10, 64)
	if err != nil || expectedRevision == 0 {
		return fmt.Sprintf("ERROR: invalid_expected_revision value=%q", expectedValue)
	}

	if ch.isDistributed() {
		if resp, forwarded, _ := ch.isLeaderAndForwardContext(requestCtx, cmd); forwarded {
			return resp
		}
		replay := false
		if instance != "" {
			state := ch.Cluster.RaftManager.GetFSM()
			if state == nil || !state.SupportsTruncateReceipts() {
				return "ERROR: truncate_receipt_unsupported reason=\"all active brokers must support lifecycle protocol 7\""
			}
			if definition, found := state.GetTopicDefinition(topicName); found {
				var checkErr error
				replay, checkErr = definition.CheckTruncate(expectedRevision, instance)
				if checkErr != nil {
					return formatTruncateError(topicName, expectedRevision, checkErr)
				}
			}
		}
		if _, err := ch.prepareTruncateDependencies(topicName, replay); err != nil {
			if errors.Is(err, topic.ErrTopicDeleteBlocked) {
				return fmt.Sprintf("ERROR: topic_truncate_blocked topic=%s reason=%q", topicName, err.Error())
			}
			return fmt.Sprintf("ERROR: truncate_topic_failed topic=%s reason=%q", topicName, err.Error())
		}
		result, applyErr := ch.applyAndWaitContext(requestCtx, "TOPIC_TRUNCATE", map[string]interface{}{
			"topic":             topicName,
			"expected_revision": expectedRevision,
			"expected_instance": instance,
		})
		if applyErr != nil {
			return formatTruncateError(topicName, expectedRevision, applyErr)
		}
		truncateResult, ok := result.(topic.TruncateResult)
		if !ok {
			return fmt.Sprintf("ERROR: truncate_topic_failed topic=%s reason=%q", topicName, "invalid replicated truncate result")
		}
		return formatTruncateResult(truncateResult)
	}

	if instance != "" {
		result, replay, checkErr := ch.TopicManager.TruncateRetryResult(topicName, expectedRevision, instance)
		if checkErr != nil {
			return formatTruncateError(topicName, expectedRevision, checkErr)
		}
		if replay && !result.CleanupPending {
			return formatTruncateResult(result)
		}
	}
	transactionState, err := ch.prepareTopicDependencies(topicName)
	if err != nil {
		if errors.Is(err, topic.ErrTopicDeleteBlocked) {
			return fmt.Sprintf("ERROR: topic_truncate_blocked topic=%s reason=%q", topicName, err.Error())
		}
		return fmt.Sprintf("ERROR: truncate_topic_failed topic=%s reason=%q", topicName, err.Error())
	}
	result, truncateErr := ch.TopicManager.TruncateTopicInstanceDurable(topicName, expectedRevision, instance)
	if truncateErr != nil && !result.Truncated {
		return formatTruncateError(topicName, expectedRevision, truncateErr)
	}
	var dependencyErr, completeErr error
	if truncateErr == nil {
		dependencyErr = ch.applyStandaloneTopicDependencyCleanup(topicName, transactionState)
	}
	if truncateErr == nil && dependencyErr == nil {
		completeErr = ch.TopicManager.CompleteTruncation(topicName)
	}
	if truncateErr != nil || dependencyErr != nil || completeErr != nil {
		util.Warn("Topic %s truncate committed with pending cleanup: storage=%v dependencies=%v completion=%v", topicName, truncateErr, dependencyErr, completeErr)
		result.CleanupPending = true
		return formatTruncateResult(result)
	}
	result.CleanupPending = false
	return formatTruncateResult(result)
}

func formatTruncateError(topicName string, expectedRevision uint64, err error) string {
	switch {
	case errors.Is(err, topic.ErrTopicNotFound):
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	case errors.Is(err, topic.ErrTopicRevisionConflict):
		return fmt.Sprintf("ERROR: topic_revision_conflict topic=%s expected=%d reason=%q", topicName, expectedRevision, err.Error())
	case errors.Is(err, topic.ErrTopicDeleteBlocked):
		return fmt.Sprintf("ERROR: topic_truncate_blocked topic=%s reason=%q", topicName, err.Error())
	default:
		return fmt.Sprintf("ERROR: truncate_topic_failed topic=%s reason=%q", topicName, err.Error())
	}
}

func formatTruncateResult(result topic.TruncateResult) string {
	response := fmt.Sprintf(
		"OK topic=%s truncated=%t revision=%d lifecycle_epoch=%d leo=0 hwm=0",
		result.Topic, result.Truncated, result.Definition.Revision, result.Definition.LifecycleEpoch,
	)
	if result.CleanupPending {
		response += " cleanup_pending=true"
	}
	if result.Definition.InstanceID != "" && result.Definition.TruncateRevision != 0 {
		response += " instance_id=" + result.Definition.InstanceID
	}
	if result.Replayed {
		response += " replayed=true"
	}
	return response
}

func (ch *CommandHandler) prepareTruncateDependencies(name string, replay bool) (map[string]*transaction.Snapshot, error) {
	if replay {
		// A replicated receipt is a read of a historical outcome. New memberships
		// and transactions are unrelated to that already committed operation.
		return nil, nil
	}
	return ch.prepareTopicDependencies(name)
}

// RecoverPendingTruncations resumes a standalone lifecycle transition found
// in the manifest before the broker begins serving requests.
func (ch *CommandHandler) RecoverPendingTruncations() error {
	if ch == nil || ch.TopicManager == nil || ch.isDistributed() {
		return nil
	}
	for _, definition := range ch.TopicManager.PendingTruncations() {
		if definition.Revision <= topic.InitialDefinitionRevision {
			return fmt.Errorf("invalid pending truncate revision for topic %q", definition.Name)
		}
		transactionState, err := ch.prepareTopicDependencies(definition.Name)
		if err != nil {
			return err
		}
		_, truncateErr := ch.TopicManager.TruncateTopicDurable(definition.Name, definition.Revision-1)
		if truncateErr != nil {
			return truncateErr
		}
		if err := ch.applyStandaloneTopicDependencyCleanup(definition.Name, transactionState); err != nil {
			return err
		}
		if err := ch.TopicManager.CompleteTruncation(definition.Name); err != nil {
			return err
		}
	}
	return nil
}

func (ch *CommandHandler) ensureTopicRecreationIsClean(topicName string) error {
	if ch.Coordinator != nil {
		if references := ch.Coordinator.TopicGroupReferences(topicName); len(references) != 0 {
			return fmt.Errorf("topic %q lifecycle cleanup is pending for consumer group %q", topicName, references[0].Name)
		}
	}
	if ch.TxnManager != nil {
		_, affected, err := ch.TxnManager.StateWithoutTopicReferences(topicName)
		if err != nil {
			return fmt.Errorf("topic %q lifecycle cleanup is pending: %w", topicName, err)
		}
		if len(affected) != 0 {
			return fmt.Errorf("topic %q lifecycle cleanup is pending for transaction %q", topicName, affected[0])
		}
	}
	return nil
}

func (ch *CommandHandler) prepareTopicDependencies(topicName string) (map[string]*transaction.Snapshot, error) {
	if ch.Coordinator != nil {
		if ch.isDistributed() {
			if err := ch.Coordinator.RefreshConsumerMetadataForAdmission(); err != nil {
				return nil, fmt.Errorf("%w: refresh replicated consumer groups: %v", topic.ErrTopicDeleteBlocked, err)
			}
		}
		if err := ch.Coordinator.ValidateTopicGroupCleanup(topicName); err != nil {
			return nil, fmt.Errorf("%w: %v", topic.ErrTopicDeleteBlocked, err)
		}
	}

	if ch.TxnManager == nil {
		return nil, nil
	}
	state, _, err := ch.TxnManager.StateWithoutTopicReferences(topicName)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", topic.ErrTopicDeleteBlocked, err)
	}
	return state, nil
}

func (ch *CommandHandler) applyStandaloneTopicDependencyCleanup(topicName string, transactionState map[string]*transaction.Snapshot) error {
	if ch.Coordinator != nil {
		if _, err := ch.Coordinator.DeleteInactiveGroupsForTopic(topicName); err != nil {
			return fmt.Errorf("delete inactive consumer groups for topic %q: %w", topicName, err)
		}
	}
	if transactionState != nil {
		if ch.txnJournal != nil {
			if err := ch.txnJournal.Rewrite(transactionState); err != nil {
				return fmt.Errorf("rewrite transaction journal for topic deletion: %w", err)
			}
		}
		if err := ch.TxnManager.ImportState(transactionState); err != nil {
			return fmt.Errorf("install transaction state for topic deletion: %w", err)
		}
	}
	return nil
}

func (ch *CommandHandler) closeEventSourcingTopic(topicName string) {
	if ch.ESHandler == nil {
		return
	}
	if err := ch.ESHandler.DeleteTopic(topicName); err != nil {
		util.Warn("Failed to close event sourcing metadata for deleted topic %s: %v", topicName, err)
	}
}

// handleRegisterGroup processes REGISTER_GROUP command
func (ch *CommandHandler) handleRegisterGroup(cmd string, contexts ...*ClientContext) string {
	args := parseKeyValueArgs(cmd[15:])
	topicName := args["topic"]
	topicsValue := args["topics"]
	pattern := args["pattern"]
	selectors := 0
	for _, value := range []string{topicName, topicsValue, pattern} {
		if value != "" {
			selectors++
		}
	}
	if selectors == 0 {
		return "ERROR: missing_topic command=REGISTER_GROUP"
	}
	if selectors != 1 {
		return "ERROR: invalid_subscription command=REGISTER_GROUP reason=\"specify exactly one of topic, topics, or pattern\""
	}
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=REGISTER_GROUP"
	}
	distributed := ch.isDistributed()
	if distributed {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
		if ch.Coordinator == nil {
			return coordinatorUnavailableResponse
		}
	}

	if topicsValue != "" || pattern != "" {
		var topics []string
		if pattern != "" {
			if ch.TopicManager == nil {
				if distributed {
					return fmt.Sprintf("ERROR: topic_materialization_pending pattern=%s reason=%q", pattern, "topic manager unavailable")
				}
				return fmt.Sprintf("ERROR: invalid_subscription reason=%q", "topic manager unavailable")
			}
			matched, err := ch.matchTopicPattern(pattern)
			if err != nil {
				return fmt.Sprintf("ERROR: invalid_subscription reason=%q", err.Error())
			}
			topics = matched
		} else {
			topics = strings.Split(topicsValue, ",")
		}
		partitionCounts := make(map[string]int, len(topics))
		for _, subscribed := range topics {
			partitionCount, admissionErr := ch.groupAdmissionPartitionCount(subscribed)
			if admissionErr != "" {
				return admissionErr
			}
			partitionCounts[subscribed] = partitionCount
		}
		if distributed {
			if err := ch.Coordinator.RegisterGroupSubscription(groupName, topics, pattern, partitionCounts); err != nil {
				return fmt.Sprintf("ERROR: register_group_failed reason=%q", err.Error())
			}
		} else if ch.Coordinator != nil {
			if err := ch.Coordinator.RegisterGroupSubscription(groupName, topics, pattern, partitionCounts); err != nil {
				return fmt.Sprintf("ERROR: register_group_failed reason=%q", err.Error())
			}
		} else {
			return "ERROR: coordinator_not_available"
		}
		return fmt.Sprintf("OK group=%s topics=%s pattern=%s registered=true", groupName, strings.Join(topics, ","), pattern)
	}

	partitionCount, admissionErr := ch.groupAdmissionPartitionCount(topicName)
	if admissionErr != "" {
		return admissionErr
	}

	if distributed {
		if err := ch.Coordinator.RegisterGroup(topicName, groupName, partitionCount); err != nil {
			return fmt.Sprintf("ERROR: register_group_failed reason=%q", err.Error())
		}
		return fmt.Sprintf("OK group=%s topic=%s registered=true", groupName, topicName)
	}
	if ch.Coordinator != nil {
		if err := ch.Coordinator.RegisterGroup(topicName, groupName, partitionCount); err != nil {
			return fmt.Sprintf("ERROR: register_group_failed reason=%q", err.Error())
		}
		return fmt.Sprintf("OK group=%s topic=%s registered=true", groupName, topicName)
	}
	return "ERROR: coordinator_not_available"
}

func (ch *CommandHandler) groupAdmissionPartitionCount(topicName string) (int, string) {
	if !ch.isDistributed() {
		if ch.TopicManager == nil {
			return 0, fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
		}
		localTopic := ch.TopicManager.GetTopic(topicName)
		if localTopic == nil {
			return 0, fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
		}
		return len(localTopic.Partitions), ""
	}
	fsmRef := ch.Cluster.RaftManager.GetFSM()
	if fsmRef == nil {
		return 0, coordinatorUnavailableResponse
	}
	definition, found := fsmRef.GetTopicDefinition(topicName)
	if !found {
		return 0, fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}
	if ch.TopicManager == nil {
		return 0, fmt.Sprintf("ERROR: topic_materialization_pending topic=%s reason=%q", topicName, "topic manager unavailable")
	}
	localTopic := ch.TopicManager.GetTopic(topicName)
	if localTopic == nil {
		return 0, fmt.Sprintf("ERROR: topic_materialization_pending topic=%s reason=%q", topicName, "local topic handler unavailable")
	}
	localDefinition := localTopic.Definition()
	if localDefinition.LifecycleEpoch != definition.LifecycleEpoch || localDefinition.Partitions != definition.Partitions {
		return 0, fmt.Sprintf(
			"ERROR: topic_materialization_pending topic=%s reason=%q",
			topicName,
			fmt.Sprintf("local definition mismatch: local_epoch=%d authoritative_epoch=%d local_partitions=%d authoritative_partitions=%d",
				localDefinition.LifecycleEpoch, definition.LifecycleEpoch, localDefinition.Partitions, definition.Partitions),
		)
	}
	return definition.Partitions, ""
}

// handleJoinGroup processes JOIN_GROUP command
func (ch *CommandHandler) handleJoinGroup(cmd string, ctx *ClientContext) string {
	args := parseKeyValueArgs(cmd[11:])
	if args["protocol"] == "cooperative" {
		return ch.handleCooperativeMembership(args, "join")
	}

	topicName := args["topic"]
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=JOIN_GROUP"
	}
	consumerID, ok := args["member"]
	if !ok || consumerID == "" {
		return "ERROR: missing_member command=JOIN_GROUP"
	}
	if ch.Coordinator != nil && ch.Coordinator.IsCooperativeGroup(groupName) {
		return "ERROR: cooperative_protocol_required"
	}
	multiTopic := topicName == "" && ch.Coordinator != nil && ch.Coordinator.IsSubscriptionGroup(groupName)
	if topicName == "" && !multiTopic {
		return "ERROR: missing_topic command=JOIN_GROUP"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}
	if topicName != "" {
		if _, topicErr := ch.resolveGroupOffsetTopic(groupName, topicName); topicErr != "" {
			return topicErr
		}
	}

	if generationText := args["generation"]; generationText != "" {
		generation, parseErr := strconv.Atoi(generationText)
		if parseErr != nil {
			return "ERROR: invalid_generation command=JOIN_GROUP"
		}
		if ch.Coordinator == nil {
			return "ERROR: coordinator_not_available"
		}
		assignments, resumeErr := ch.Coordinator.ResumeConsumer(groupName, consumerID, generation)
		if resumeErr != nil {
			return formatCoordinatorError(resumeErr)
		}
		ctx.MemberID = consumerID
		ctx.Generation = generation
		if multiTopic {
			topicAssignments := ch.Coordinator.GetMemberTopicAssignments(groupName, consumerID)
			return fmt.Sprintf("OK generation=%d member=%s topic_assignments=%s resumed=true", generation, consumerID, formatTopicAssignments(topicAssignments))
		}
		return fmt.Sprintf(
			"OK generation=%d member=%s assignments=%v resumed=true",
			generation,
			consumerID,
			assignments,
		)
	}

	n, err := rand.Int(rand.Reader, big.NewInt(10000))
	var randSuffix string
	if err != nil {
		util.Warn("Failed to generate random consumer suffix, falling back to time-based value: %v", err)
		randSuffix = fmt.Sprintf("%04d", time.Now().UnixNano()%10000)
	} else {
		randSuffix = fmt.Sprintf("%04d", n.Int64())
	}
	consumerID = fmt.Sprintf("%s-%s", consumerID, randSuffix)

	var joined coordinator.ConsumerJoinResult
	if ch.isDistributed() {
		if ch.Coordinator == nil {
			return coordinatorUnavailableResponse
		}
		// Group creation belongs to the selected offsets-partition leader.  Do
		// it only after checkCoordinator has established durable ownership; the
		// old CREATE-topic convenience registration could publish before the
		// internal offsets topology existed.
		if ch.Coordinator.GetGroup(groupName) == nil {
			topic := ch.TopicManager.GetTopic(topicName)
			if topic == nil {
				return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
			}
			if err := ch.Coordinator.RegisterGroup(topicName, groupName, len(topic.Partitions)); err != nil {
				return formatJoinAdmissionError(err, "register_group_failed")
			}
		}
		joined, err = ch.Coordinator.AddConsumerWithResult(groupName, consumerID)
		if err != nil {
			return formatJoinAdmissionError(err, "coordinator_not_available")
		}
	} else {
		if ch.Coordinator != nil {
			if ch.Coordinator.GetGroup(groupName) == nil {
				topic := ch.TopicManager.GetTopic(topicName)
				if topic == nil {
					return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
				}

				err := ch.Coordinator.RegisterGroup(topicName, groupName, len(topic.Partitions))
				if err != nil {
					return fmt.Sprintf("ERROR: register_group_failed reason=%q", err.Error())
				}
			}

			joined, err = ch.Coordinator.AddConsumerWithResult(groupName, consumerID)
			if err != nil {
				util.Error("failed to join %s: %v", groupName, err)
				return formatCoordinatorError(err)
			}
		} else {
			return "ERROR: coordinator_not_available"
		}
	}

	ctx.MemberID = consumerID
	ctx.Generation = joined.Generation
	if multiTopic {
		return fmt.Sprintf("OK generation=%d member=%s topic_assignments=%s", ctx.Generation, ctx.MemberID, formatTopicAssignments(joined.TopicAssignments))
	}
	util.Info("✅ Joined group '%s' member '%s' generation '%d' with partitions: %v", groupName, ctx.MemberID, ctx.Generation, joined.Assignments)
	return fmt.Sprintf("OK generation=%d member=%s assignments=%v", ctx.Generation, ctx.MemberID, joined.Assignments)
}

// handleSyncGroup processes SYNC_GROUP command
func (ch *CommandHandler) handleSyncGroup(cmd string, contexts ...*ClientContext) string {
	args := parseKeyValueArgs(cmd[11:])

	topicName := args["topic"]
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=SYNC_GROUP"
	}
	memberID, ok := args["member"]
	if !ok || memberID == "" {
		return "ERROR: missing_member command=SYNC_GROUP"
	}
	multiTopic := topicName == "" && ch.Coordinator != nil && ch.Coordinator.IsSubscriptionGroup(groupName)
	if topicName == "" && !multiTopic {
		return "ERROR: missing_topic command=SYNC_GROUP"
	}

	if ch.Coordinator == nil {
		return "ERROR: coordinator_not_available"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}
	if topicName != "" {
		if _, topicErr := ch.resolveGroupOffsetTopic(groupName, topicName); topicErr != "" {
			return topicErr
		}
	}

	generationText := args["generation"]
	if generationText == "" {
		return "ERROR: missing_generation command=SYNC_GROUP"
	}
	generation, parseErr := strconv.Atoi(generationText)
	if parseErr != nil {
		return "ERROR: invalid_generation command=SYNC_GROUP"
	}
	assignments, syncErr := ch.Coordinator.ResumeConsumer(groupName, memberID, generation)
	if syncErr != nil {
		return formatCoordinatorError(syncErr)
	}
	if multiTopic {
		return fmt.Sprintf("OK generation=%d member=%s topic_assignments=%s", generation, memberID, formatTopicAssignments(ch.Coordinator.GetMemberTopicAssignments(groupName, memberID)))
	}
	return fmt.Sprintf("OK generation=%d member=%s assignments=%v", generation, memberID, assignments)
}

func formatTopicAssignments(assignments []coordinator.TopicPartition) string {
	parts := make([]string, 0, len(assignments))
	for _, assignment := range assignments {
		parts = append(parts, fmt.Sprintf("%s:P%d", assignment.Topic, assignment.Partition))
	}
	return strings.Join(parts, ",")
}

// handleLeaveGroup processes LEAVE_GROUP command
func (ch *CommandHandler) handleLeaveGroup(cmd string) string {
	args := parseKeyValueArgs(cmd[12:])
	if args["protocol"] == "cooperative" {
		return ch.handleCooperativeMembership(args, "leave")
	}

	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=LEAVE_GROUP"
	}
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=LEAVE_GROUP"
	}
	consumerID, ok := args["member"]
	if !ok || consumerID == "" {
		return "ERROR: missing_member command=LEAVE_GROUP"
	}

	generationText := args["generation"]
	if generationText == "" {
		return "ERROR: missing_generation command=LEAVE_GROUP"
	}
	generation, parseErr := strconv.Atoi(generationText)
	if parseErr != nil {
		return "ERROR: invalid_generation command=LEAVE_GROUP"
	}
	if ch.Coordinator == nil {
		return "ERROR: coordinator_not_available"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}

	}
	if _, topicErr := ch.resolveGroupOffsetTopic(groupName, topicName); topicErr != "" {
		return topicErr
	}
	if errResp := ch.Coordinator.ValidateMemberGeneration(groupName, consumerID, generation); errResp != "" {
		return errResp
	}
	if ch.isDistributed() {
		if err := ch.Coordinator.RemoveConsumerForGeneration(groupName, consumerID, generation); err != nil {
			return formatCoordinatorError(err)
		}
	} else {
		if ch.Coordinator != nil {
			if err := ch.Coordinator.RemoveConsumerForGeneration(groupName, consumerID, generation); err != nil {
				return formatCoordinatorError(err)
			}
		}
	}
	return fmt.Sprintf("OK group=%s member=%s left=true", groupName, consumerID)
}

// handleListOffsets processes LIST_OFFSETS topic=<name> [partition=<N>].
func (ch *CommandHandler) handleListOffsets(cmd string, ctx *ClientContext) string {
	argsText := ""
	if len(cmd) > len("LIST_OFFSETS") {
		argsText = strings.TrimSpace(cmd[len("LIST_OFFSETS"):])
	}
	args := parseKeyValueArgs(argsText)
	if authResp := ch.authenticateInline(args, ctx); authResp != "" {
		return authResp
	}
	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=LIST_OFFSETS"
	}

	t := ch.TopicManager.GetTopic(topicName)
	if t == nil {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}
	definition := t.Definition()
	if authResp := ch.authorizeTopicRead(definition.Policy, ctx); authResp != "" {
		return fmt.Sprintf("%s topic=%s", authResp, topicName)
	}

	first, count := 0, definition.Partitions
	if partitionStr := args["partition"]; partitionStr != "" {
		partition, err := strconv.Atoi(partitionStr)
		if err != nil {
			return "ERROR: invalid_partition command=LIST_OFFSETS"
		}
		first, count = partition, 1
	}

	entries := make([]string, 0, count)
	for i := range count {
		partition := first + i
		p, err := t.GetPartition(partition)
		if err != nil {
			return fmt.Sprintf("ERROR: partition_not_found partition=%d", partition)
		}
		r, err := consumerOffsetRange(p, topicName)
		if err != nil {
			return err.Error()
		}
		entries = append(entries, fmt.Sprintf("P%d:earliest=%d:latest=%d:leo=%d:hwm=%d", p.ID(), r.Earliest, r.Latest, r.LEO, r.HWM))
	}

	return fmt.Sprintf("OK topic=%s partitions=%d offsets=%s", topicName, len(entries), strings.Join(entries, ","))
}

// handleFetchOffset processes FETCH_OFFSET command
func (ch *CommandHandler) handleFetchOffset(cmd string) string {
	args := parseKeyValueArgs(cmd[13:])
	partitionList, batch := args["partitions"]
	if batch {
		for _, option := range []string{"partition", "cooperative_check", "include_found", "include_epoch"} {
			if _, present := args[option]; present {
				return "ERROR: invalid_partition command=FETCH_OFFSET reason=\"partitions cannot be combined with single-partition options\""
			}
		}
	} else if args["cooperative_check"] == "true" {
		return ch.handleCooperativeReadCheck(args)
	}

	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=FETCH_OFFSET"
	}
	var partition int
	var partitions []int
	if batch {
		var err error
		partitions, err = parseFetchOffsetPartitions(partitionList)
		if err != nil {
			return fmt.Sprintf("ERROR: invalid_partition command=FETCH_OFFSET reason=%q", err.Error())
		}
	} else {
		partitionStr := args["partition"]
		if partitionStr == "" {
			return "ERROR: missing_partition command=FETCH_OFFSET"
		}
		var err error
		partition, err = strconv.Atoi(partitionStr)
		if err != nil {
			return "ERROR: invalid_partition"
		}
	}
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=FETCH_OFFSET"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}

	if ch.Coordinator == nil {
		return "ERROR: offset_manager_not_available"
	}

	group := ch.Coordinator.GetGroup(groupName)
	if group == nil {
		return fmt.Sprintf("ERROR: group_not_found group=%s", groupName)
	}
	if len(group.Topics) > 0 {
		matched := false
		for _, subscribed := range group.Topics {
			if subscribed == topicName {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Sprintf("ERROR: topic_not_assigned_to_group actual=%s", topicName)
		}
	}

	offsetTopic := topicName
	if len(group.Topics) == 0 {
		var ok bool
		offsetTopic, ok = resolveOffsetTopic(group.TopicName, topicName)
		if !ok {
			return fmt.Sprintf("ERROR: topic_not_assigned_to_group expected=%s actual=%s", group.TopicName, topicName)
		}
	}

	if batch {
		offsets, err := ch.Coordinator.GetStableOffsets(groupName, offsetTopic, partitions)
		if err != nil {
			return formatCoordinatorError(err)
		}
		pairs := make([]wire.OffsetPair, len(partitions))
		for i, partition := range partitions {
			pairs[i] = wire.OffsetPair{Partition: partition, Offset: offsets[i]}
		}
		encoded, err := wire.EncodeOffsetPairs(pairs)
		if err != nil {
			return formatCoordinatorError(err)
		}
		return "OK offsets=" + encoded
	}

	offset, isFind, readErr := ch.Coordinator.GetStableOffset(groupName, offsetTopic, partition)
	if readErr != nil {
		return formatCoordinatorError(readErr)
	}
	if strings.EqualFold(args["include_found"], "true") {
		if strings.EqualFold(args["include_epoch"], "true") {
			return fmt.Sprintf("OK offset=%d found=%t registration_epoch=%d", offset, isFind, ch.Coordinator.GetRegistrationEpoch(groupName))
		}
		return fmt.Sprintf("OK offset=%d found=%t", offset, isFind)
	}

	return fmt.Sprintf("OK offset=%d", offset)
}

func parseFetchOffsetPartitions(value string) ([]int, error) {
	// A signed 64-bit decimal partition ID and its separator fit in 21 bytes.
	if len(value) > 21*wire.MaxOffsetPairs || strings.Count(value, ",") >= wire.MaxOffsetPairs {
		return nil, fmt.Errorf("partition list exceeds the limit of %d entries", wire.MaxOffsetPairs)
	}
	entries := strings.Split(value, ",")
	partitions := make([]int, 0, len(entries))
	seen := make(map[int]struct{}, len(entries))
	for _, entry := range entries {
		partition, err := strconv.Atoi(entry)
		if err != nil || partition < 0 {
			return nil, fmt.Errorf("invalid partition %q", entry)
		}
		if _, duplicate := seen[partition]; duplicate {
			return nil, fmt.Errorf("duplicate partition %d", partition)
		}
		seen[partition] = struct{}{}
		partitions = append(partitions, partition)
	}
	return partitions, nil
}

// handleGroupStatus processes GROUP_STATUS command
func (ch *CommandHandler) handleGroupStatus(cmd string) string {
	args := parseKeyValueArgs(cmd[13:])
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=GROUP_STATUS"
	}

	if ch.Coordinator == nil {
		return "ERROR: coordinator_not_available"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}

	status, err := ch.Coordinator.GetGroupStatus(groupName)
	if err != nil {
		return fmt.Sprintf("ERROR: group_status_failed reason=%q", err.Error())
	}

	status.Status = "OK"

	statusJSON, err := json.Marshal(status)
	if err != nil {
		return fmt.Sprintf("ERROR: marshal_status_failed reason=%q", err.Error())
	}
	return string(statusJSON)
}

// handleHeartbeat processes HEARTBEAT command
func (ch *CommandHandler) handleHeartbeat(cmd string) string {
	args := parseKeyValueArgs(cmd[10:])
	if args["protocol"] == "cooperative" {
		return ch.handleCooperativeMembership(args, "heartbeat")
	}

	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=HEARTBEAT"
	}
	groupName, ok := args["group"]
	if !ok || groupName == "" {
		return "ERROR: missing_group command=HEARTBEAT"
	}
	consumerID, ok := args["member"]
	if !ok || consumerID == "" {
		return "ERROR: missing_member command=HEARTBEAT"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupName)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}

	if ch.Coordinator == nil {
		return "ERROR: coordinator_not_available"
	}
	if _, topicErr := ch.resolveGroupOffsetTopic(groupName, topicName); topicErr != "" {
		return topicErr
	}

	generationText := args["generation"]
	if generationText == "" {
		return "ERROR: missing_generation command=HEARTBEAT"
	}
	generation, parseErr := strconv.Atoi(generationText)
	if parseErr != nil {
		return "ERROR: invalid_generation command=HEARTBEAT"
	}
	if err := ch.Coordinator.RecordHeartbeatForGeneration(groupName, consumerID, generation); err != nil {
		return formatCoordinatorError(err)
	}
	return fmt.Sprintf("OK member=%s generation=%d", consumerID, generation)
}

// handleCommitOffset processes COMMIT_OFFSET command
func (ch *CommandHandler) handleCommitOffset(cmd string) string {
	args := parseKeyValueArgs(cmd[14:])
	validateOnly := strings.EqualFold(args["validate_only"], "true")

	ownershipOnly := strings.EqualFold(args["ownership_only"], "true")
	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=COMMIT_OFFSET"
	}
	partitionStr, ok := args["partition"]
	if !ok || partitionStr == "" {
		return "ERROR: missing_partition command=COMMIT_OFFSET"
	}
	partition, err := strconv.Atoi(partitionStr)
	if err != nil || partition < 0 {
		return "ERROR: invalid_partition"
	}
	groupID, ok := args["group"]
	if !ok || groupID == "" {
		return "ERROR: missing_group command=COMMIT_OFFSET"
	}
	offsetStr, ok := args["offset"]
	if !ok || offsetStr == "" {
		return "ERROR: missing_offset command=COMMIT_OFFSET"
	}
	offset, err := strconv.ParseUint(offsetStr, 10, 64)
	if err != nil {
		return "ERROR: invalid_offset"
	}
	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupID)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}
	offsetTopic, offsetTopicErr := ch.resolveGroupOffsetTopic(groupID, topicName)
	if offsetTopicErr != "" {
		return offsetTopicErr
	}
	if ch.Coordinator == nil {
		return "ERROR: offset_manager_not_available"
	}
	if text := args["registration_epoch"]; text != "" {
		epoch, parseErr := strconv.ParseUint(text, 10, 64)
		if parseErr != nil || epoch == 0 || epoch != ch.Coordinator.GetRegistrationEpoch(groupID) {
			return fmt.Sprintf("ERROR: group_epoch_mismatch group=%s", groupID)
		}
	}
	if args["ownership"] != "" {
		return ch.handleCooperativeCommit(args, partition, offset)
	}
	memberID := args["member"]
	if memberID == "" {
		return "ERROR: missing_member command=COMMIT_OFFSET"
	}
	generationText := args["generation"]
	if generationText == "" {
		return "ERROR: missing_generation command=COMMIT_OFFSET"
	}
	generation, genErr := strconv.Atoi(generationText)
	if genErr != nil {
		return "ERROR: invalid_generation command=COMMIT_OFFSET"
	}
	if errResp := ch.Coordinator.ValidateTopicPartitionOwnershipFailure(groupID, memberID, generation, offsetTopic, partition); errResp != "" {
		return errResp
	}
	if validateOnly && ownershipOnly {
		return "OK validated=true"
	}
	if current, ok := ch.Coordinator.GetOffset(groupID, offsetTopic, partition); ok && offset < current {
		return formatCoordinatorError(fmt.Errorf("offset regression group=%s topic=%s partition=%d current=%d got=%d", groupID, offsetTopic, partition, current, offset))
	}
	if validateOnly {
		return "OK validated=true"
	}

	// The coordinator selected from the replicated controller metadata owns this
	// group. Its __consumer_offsets partition is the durable source of truth;
	// do not mirror a new commit through the controller Raft FSM. A follower
	// can legitimately not have this group's reconstructed in-memory state, so
	// mirroring would turn a durable commit into a false group_not_found error.
	err = ch.Coordinator.ValidateAndCommit(groupID, offsetTopic, partition, offset, generation, memberID)
	if err != nil {
		return formatCoordinatorError(err)
	}
	return "OK"
}

// handleBatchCommit processes BATCH_COMMIT topic=T1 group=G1 generation=1 member=M1 offsets=P0:10,P1:20...
func (ch *CommandHandler) handleBatchCommit(cmd string, contexts ...*ClientContext) string {
	args := parseKeyValueArgs(cmd[13:])
	if args["reservation_action"] != "" {
		return ch.handleTransactionReservationCommand(cmd, firstClientContext(contexts))
	}
	if args["ownerships"] != "" {
		return ch.handleCooperativeBatchCommit(args)
	}

	topicName := args["topic"]
	encodedTopicOffsets := args["topic_offsets"]
	if topicName == "" && encodedTopicOffsets == "" {
		return "ERROR: missing_topic command=BATCH_COMMIT"
	}
	groupID := args["group"]
	if groupID == "" {
		return "ERROR: missing_group command=BATCH_COMMIT"
	}
	memberID := args["member"]
	if memberID == "" {
		return "ERROR: missing_member command=BATCH_COMMIT"
	}
	generationText := args["generation"]
	if generationText == "" {
		return "ERROR: missing_generation command=BATCH_COMMIT"
	}
	generation, genErr := strconv.Atoi(generationText)
	if genErr != nil {
		return "ERROR: invalid_generation command=BATCH_COMMIT"
	}
	if encodedTopicOffsets != "" {
		registrationEpoch, epochErr := strconv.ParseUint(args["registration_epoch"], 10, 64)
		if epochErr != nil || registrationEpoch == 0 {
			return "ERROR: invalid_group_epoch"
		}
		payload, err := base64.RawURLEncoding.DecodeString(encodedTopicOffsets)
		if err != nil {
			return "ERROR: invalid_batch_commit_format"
		}
		offsetsByTopic := make(map[string][]coordinator.OffsetItem)
		if err := json.Unmarshal(payload, &offsetsByTopic); err != nil || len(offsetsByTopic) == 0 {
			return "ERROR: invalid_batch_commit_format"
		}
		if ch.Coordinator == nil {
			return "ERROR: offset_manager_not_available"
		}
		if ch.isDistributed() {
			coordAddr, isCoord, coordErr := ch.checkCoordinator(groupID)
			if coordErr != nil {
				return formatCoordinatorRouteError(coordErr)
			}
			if !isCoord {
				return notCoordinatorResponse(coordAddr)
			}
		}
		err = ch.Coordinator.ValidateAndCommitTopicOffsetsBulkForEpoch(groupID, memberID, generation, registrationEpoch, offsetsByTopic)
		if err != nil {
			return formatReplicatedGroupError(err, "raft_batch_apply_failed")
		}
		total := 0
		for _, offsets := range offsetsByTopic {
			total += len(offsets)
		}
		return fmt.Sprintf("OK batched=%d topics=%d", total, len(offsetsByTopic))
	}
	offsetTopic, offsetTopicErr := ch.resolveGroupOffsetTopic(groupID, topicName)
	if offsetTopicErr != "" {
		return offsetTopicErr
	}
	if ch.Coordinator == nil {
		return "ERROR: offset_manager_not_available"
	}

	if ch.isDistributed() {
		coordAddr, isCoord, coordErr := ch.checkCoordinator(groupID)
		if coordErr != nil {
			return formatCoordinatorRouteError(coordErr)
		}
		if !isCoord {
			return notCoordinatorResponse(coordAddr)
		}
	}

	partitionData := args["offsets"]
	if partitionData == "" {
		return "ERROR: invalid_batch_commit_format"
	}
	pairs, pairErr := wire.DecodeOffsetPairs(partitionData)
	if pairErr != nil {
		return fmt.Sprintf("ERROR: invalid_batch_commit_entry reason=%q", pairErr.Error())
	}

	offsetList := make([]coordinator.OffsetItem, 0, len(pairs))
	for _, pair := range pairs {
		if errResp := ch.ValidateOwnershipFailure(groupID, memberID, generation, pair.Partition); errResp != "" {
			util.Warn("Batch commit ownership rejected for partition %d: %s", pair.Partition, errResp)
			return errResp
		}
		offsetList = append(offsetList, coordinator.OffsetItem{Partition: pair.Partition, Offset: pair.Offset})
	}

	if len(offsetList) == 0 {
		util.Warn("Batch commit received but no valid offsets parsed from: %s", partitionData)
		return "ERROR: no_valid_offsets"
	}

	// As with COMMIT_OFFSET, write only through the selected coordinator's
	// __consumer_offsets partition. BATCH_OFFSET remains an FSM replay
	// compatibility command for historical logs, not a live write protocol.
	err := ch.Coordinator.ValidateAndCommitOffsetsBulk(groupID, offsetTopic, memberID, generation, offsetList)
	if err != nil {
		return formatCoordinatorError(err)
	}

	return fmt.Sprintf("OK batched=%d", len(offsetList))
}
func (ch *CommandHandler) handleFindCoordinator(cmd string) string {
	args := parseKeyValueArgs(cmd[17:]) // len("FIND_COORDINATOR ") = 17
	coordKey := args["group"]
	coordType := "group"
	txnID := ""
	if coordKey == "" {
		txnID = firstNonEmpty(args["transactional_id"], args["txn"], args["transaction"])
		if txnID == "" {
			return "ERROR: missing_coordinator_key command=FIND_COORDINATOR"
		}
		coordType = "transaction"
	}

	host := "localhost"
	port := ch.Config.BrokerPort

	if ch.isDistributed() {
		coordID := ""
		var err error
		if txnID != "" {
			coordID, _, _, err = ch.Cluster.Router.FindTransactionCoordinator(txnID)
		} else {
			coordID, _, err = ch.Cluster.Router.FindCoordinator(coordKey)
		}
		if err != nil {
			return fmt.Sprintf("ERROR: find_coordinator_failed reason=%q", err.Error())
		}

		if coordID == ch.Cluster.Router.BrokerID() {
			if ch.Config.AdvertisedClientHost != "" {
				host = ch.Config.AdvertisedClientHost
			}
			if ch.Config.AdvertisedBrokerPort > 0 {
				port = ch.Config.AdvertisedBrokerPort
			}
			return fmt.Sprintf("OK coordinator_id=%s coordinator_type=%s host=%s port=%d", coordID, coordType, host, port)
		}

		if fsm := ch.Cluster.RaftManager.GetFSM(); fsm != nil {
			if broker := fsm.GetBroker(coordID); broker != nil && broker.ClientAddr != "" {
				if brokerHost, brokerPort, err := net.SplitHostPort(broker.ClientAddr); err == nil {
					parsedPort, _ := strconv.Atoi(brokerPort)
					if brokerHost != "" && parsedPort > 0 {
						return fmt.Sprintf("OK coordinator_id=%s coordinator_type=%s host=%s port=%d", coordID, coordType, brokerHost, parsedPort)
					}
				}
			}
		}

		var resp string
		var fwdErr error
		if txnID != "" {
			resp, fwdErr = ch.Cluster.Router.ForwardToTransactionCoordinator(txnID, cmd)
		} else {
			resp, fwdErr = ch.Cluster.Router.ForwardToCoordinator(coordKey, cmd)
		}
		if fwdErr != nil {
			return fmt.Sprintf("ERROR: forward_to_coordinator_failed reason=%q", fwdErr.Error())
		}
		return resp
	}

	if ch.Config.AdvertisedClientHost != "" {
		host = ch.Config.AdvertisedClientHost
	}
	if ch.Config.AdvertisedBrokerPort > 0 {
		port = ch.Config.AdvertisedBrokerPort
	}
	return fmt.Sprintf("OK coordinator_id=standalone coordinator_type=%s host=%s port=%d", coordType, host, port)
}
