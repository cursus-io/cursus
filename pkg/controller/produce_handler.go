package controller

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/cursus-io/cursus/pkg/ackpolicy"
	"github.com/cursus-io/cursus/pkg/aggregate"
	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

const unassignedLeaderOffset = uint64(math.MaxUint64)

func markLeaderOffsetsUnassigned(messages []types.Message) {
	for i := range messages {
		messages[i].Offset = unassignedLeaderOffset
	}
}

func appendedLeaderMessages(messages []types.Message) []types.Message {
	appended := make([]types.Message, 0, len(messages))
	for i := range messages {
		if messages[i].Offset != unassignedLeaderOffset {
			appended = append(appended, messages[i])
		}
	}
	return appended
}

// A fenced response after an append has an unknown outcome. Only an exact
// idempotent ordinary publish may retry it, and only when a newer leader term
// is visible for the same topic instance and lifecycle. The new leader still
// verifies the producer epoch, sequence and committed boundary.
func publishHandoffDecision(command types.MessageCommand, before clusterController.PartitionReplicationSnapshot, instance string, current *fsm.PartitionMetadata, definition *topic.Definition) (retry, waiting bool) {
	if !command.IsIdempotent || command.ConsumerRoute != nil || command.Topic == config.ConsumerOffsetsTopicName ||
		instance == "" || current == nil || definition == nil || definition.InstanceID != instance ||
		current.LifecycleEpoch != before.LifecycleEpoch || definition.LifecycleEpoch != before.LifecycleEpoch ||
		current.PartitionCount != before.PartitionCount || current.LeaderEpoch < before.LeaderEpoch {
		return false, false
	}
	selection, err := ackpolicy.Parse(command.Acks)
	if err != nil || !selection.SupportsIdempotence() || len(command.Messages) == 0 {
		return false, false
	}
	for _, message := range command.Messages {
		if message.ProducerID == "" || message.SeqNum == 0 || message.TransactionalID != "" || message.TransactionMarker != "" {
			return false, false
		}
	}
	if current.LeaderEpoch > before.LeaderEpoch && current.Leader != "" {
		return true, false
	}
	// A remote commit rejection may precede application of the new Raft
	// epoch on this broker. An unchanged, matching fence can be observed
	// briefly; inconsistent same-epoch leaders and changed lifecycles cannot.
	return false, current.LeaderEpoch > before.LeaderEpoch || current.Leader == before.Leader
}

func awaitPublishHandoff(ctx context.Context, command types.MessageCommand, before clusterController.PartitionReplicationSnapshot, instance string, state func() (*fsm.PartitionMetadata, *topic.Definition)) bool {
	ctx, cancel := context.WithTimeout(ctx, DefaultFSMApplyTimeout)
	defer cancel()
	delay := 25 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return false
		}
		current, definition := state()
		retry, waiting := publishHandoffDecision(command, before, instance, current, definition)
		if retry || !waiting {
			return retry
		}
		if err := waitForContext(ctx, delay); err != nil {
			return false
		}
		delay = min(2*delay, 250*time.Millisecond)
	}
}

func (ch *CommandHandler) publishReplicationErrorResponse(ctx context.Context, offset uint64, err error, command types.MessageCommand, before clusterController.PartitionReplicationSnapshot, source *topic.Topic) string {
	if errors.Is(err, clusterController.ErrPartitionLeaderFenced) && source != nil {
		instance := source.Definition().InstanceID
		state := ch.Cluster.RaftManager.GetFSM()
		if awaitPublishHandoff(ctx, command, before, instance, func() (*fsm.PartitionMetadata, *topic.Definition) {
			if ch.TopicManager.GetTopic(command.Topic) != source {
				return nil, nil
			}
			return state.GetLeaderElectionState(command.Topic, command.Partition)
		}) {
			// The old attempt may have committed. Do not claim nonacceptance or
			// change the wire classification of fencing for other operations.
			return fmt.Sprintf("ERROR: replication_unavailable outcome=unknown offset=%d reason=%q", offset, err)
		}
	}
	return ch.replicationErrorResponse(offset, err)
}

func duplicateAcknowledgementOffset(p *topic.Partition, messages []types.Message) (uint64, error) {
	if len(messages) == 0 {
		return 0, fmt.Errorf("duplicate acknowledgement has no messages")
	}
	last := messages[len(messages)-1]
	offset, found, err := p.ProducerSequenceOffset(last.ProducerID, last.Epoch, last.SeqNum)
	if err != nil {
		return 0, fmt.Errorf("resolve duplicate producer sequence: %w", err)
	}
	if !found {
		return 0, fmt.Errorf(
			"duplicate producer sequence offset is unavailable: producer=%s epoch=%d seq=%d",
			last.ProducerID,
			last.Epoch,
			last.SeqNum,
		)
	}
	return offset, nil
}

func duplicateReplicationMessages(p *topic.Partition, messages []types.Message) ([]types.Message, uint64, error) {
	if len(messages) == 0 {
		return nil, 0, fmt.Errorf("duplicate replication has no messages")
	}
	recovered := make([]types.Message, 0, len(messages))
	var lastOffset uint64
	for _, message := range messages {
		offset, found, err := p.ProducerSequenceOffset(message.ProducerID, message.Epoch, message.SeqNum)
		if err != nil {
			return nil, 0, fmt.Errorf("resolve duplicate producer sequence: %w", err)
		}
		if !found {
			return nil, 0, fmt.Errorf("duplicate producer sequence offset is unavailable: producer=%s epoch=%d seq=%d", message.ProducerID, message.Epoch, message.SeqNum)
		}
		stored, err := p.ReadMessages(offset, 1)
		if err != nil {
			return nil, 0, fmt.Errorf("read duplicate producer sequence: %w", err)
		}
		if len(stored) != 1 || stored[0].Offset != offset {
			return nil, 0, fmt.Errorf("duplicate producer sequence record is unavailable: producer=%s epoch=%d seq=%d offset=%d", message.ProducerID, message.Epoch, message.SeqNum, offset)
		}
		recovered = append(recovered, stored[0])
		lastOffset = offset
	}
	return recovered, lastOffset, nil
}

// handlePublish processes PUBLISH command
func (ch *CommandHandler) handlePublish(cmd string, ctx ...*ClientContext) (response string) {
	var clientCtx *ClientContext
	if len(ctx) > 0 {
		clientCtx = ctx[0]
	}
	requestCtx := clientCtx.RequestContext()
	args := parseKeyValueArgs(cmd[8:])
	if authResp := ch.authenticateInline(args, clientCtx); authResp != "" {
		return authResp
	}
	var err error

	topicName, ok := args["topic"]
	if !ok || topicName == "" {
		return "ERROR: missing_topic command=PUBLISH"
	}
	if topicName == config.ConsumerOffsetsTopicName {
		if err := ch.consumerReadinessError(); err != nil {
			return err.Error()
		}
	}

	message, ok := args["message"]
	if !ok || message == "" {
		return "ERROR: missing_message command=PUBLISH"
	}

	producerID, ok := args["producerId"]
	if !ok || producerID == "" {
		return "ERROR: missing_producer_id command=PUBLISH"
	}
	if topicName == config.ConsumerOffsetsTopicName && (clientCtx == nil || !clientCtx.Internal) {
		return fmt.Sprintf("ERROR: internal_topic_write_forbidden topic=%s", topicName)
	}

	acks, ok := args["acks"]
	if !ok || acks == "" {
		acks = "1"
	}

	isIdempotent := false
	if val, ok := args["isIdempotent"]; ok {
		valLower := strings.ToLower(val)
		switch valLower {
		case "true":
			isIdempotent = true
		case "false":
			isIdempotent = false
		default:
			return fmt.Sprintf("ERROR: invalid_is_idempotent value=%s", val)
		}
	}

	ackSelection, ackErr := ackpolicy.Parse(acks)
	if ackErr != nil {
		return fmt.Sprintf("ERROR: invalid_acks value=%s", acks)
	}
	acks = ackSelection.Requested
	defer func() {
		if clientCtx != nil && clientCtx.Internal {
			return
		}
		result := "success"
		if protocol.IsErrorResponse(response) {
			result = "failure"
		}
		metrics.PublishAcknowledgements.WithLabelValues(string(ackSelection.Mode), result).Inc()
	}()

	var seqNum uint64
	if seqNumStr, ok := args["seqNum"]; ok {
		seqNum, err = strconv.ParseUint(seqNumStr, 10, 64)
		if err != nil {
			return fmt.Sprintf("ERROR: invalid_seq_num reason=%q", err.Error())
		}
	}

	var epoch int64
	if epochStr, ok := args["epoch"]; ok {
		epoch, err = strconv.ParseInt(epochStr, 10, 64)
		if err != nil {
			return fmt.Sprintf("ERROR: invalid_epoch reason=%q", err.Error())
		}
	}

	var aggregateVersion uint64
	if aggregateVersionStr, ok := args["aggregate_version"]; ok && aggregateVersionStr != "" {
		aggregateVersion, err = strconv.ParseUint(aggregateVersionStr, 10, 64)
		if err != nil {
			return fmt.Sprintf("ERROR: invalid_aggregate_version reason=%q", err)
		}
		if aggregateVersion == 0 {
			return "ERROR: invalid_aggregate_version reason=must_be_positive"
		}
	}

	schemaVersion := uint32(0)
	if schemaVersionStr, ok := args["schema_version"]; ok && schemaVersionStr != "" {
		parsed, parseErr := strconv.ParseUint(schemaVersionStr, 10, 32)
		if parseErr != nil {
			return fmt.Sprintf("ERROR: invalid_schema_version reason=%q", parseErr.Error())
		}
		schemaVersion = uint32(parsed)
	}

	partition := -1
	if partitionStr, ok := args["partition"]; ok {
		parsedPartition, parseErr := strconv.Atoi(partitionStr)
		if parseErr != nil {
			return fmt.Sprintf("ERROR: invalid_partition reason=%q", parseErr.Error())
		}
		partition = parsedPartition
	}

	var ackResp types.AckResponse
	t, waitErr := ch.waitForTopicContext(requestCtx, topicName)
	if waitErr != nil {
		return "ERROR: request_cancelled"
	}
	if t == nil {
		util.Warn("ch publish: topic '%s' does not exist after retries", topicName)
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}
	if t.Policy.AggregateReplay && !strings.EqualFold(args["internal_txn_publish"], "true") {
		return fmt.Sprintf("ERROR: aggregate_publish_requires_append_stream topic=%s", topicName)
	}
	if strings.EqualFold(args["internal_txn_publish"], "true") {
		if clientCtx == nil || !clientCtx.Internal {
			return "ERROR: internal_txn_publish_forbidden command=PUBLISH"
		}
		if !t.PolicySnapshot().CanWrite() {
			return fmt.Sprintf("ERROR: NOT_AUTHORIZED_FOR_TOPIC topic=%s operation=write", topicName)
		}
	} else if authResp := ch.authorizeTopicWrite(t.PolicySnapshot(), clientCtx); authResp != "" {
		return fmt.Sprintf("%s topic=%s", authResp, topicName)
	}
	effectiveIdempotent := isIdempotent || ch.Config.EnableIdempotence || t.IsIdempotent
	if topicName == config.ConsumerOffsetsTopicName && clientCtx != nil && clientCtx.Internal {
		// Broker-owned metadata uses committed record revisions for replay.
		// Its writer has no producer sequence, even when global idempotence is on.
		effectiveIdempotent = t.IsIdempotent
	}
	if effectiveIdempotent && !ackSelection.SupportsIdempotence() {
		return "ERROR: invalid_acks reason=\"idempotent publish requires acks=all or acks=-1\""
	}

	controlBatchVersion, errResp := parseControlBatchVersion(args["control_batch_version"])
	if errResp != "" {
		return errResp
	}
	controlBatchCoordinatorEpoch, errResp := parseControlBatchCoordinatorEpoch(args["control_batch_coordinator_epoch"])
	if errResp != "" {
		return errResp
	}
	controlBatchKey, errResp := parseControlBatchBytes(args["control_batch_key"], "key")
	if errResp != "" {
		return errResp
	}
	controlBatchValue, errResp := parseControlBatchBytes(args["control_batch_value"], "value")
	if errResp != "" {
		return errResp
	}

	msg := &types.Message{
		Payload:                      message,
		Key:                          args["key"],
		ProducerID:                   producerID,
		SeqNum:                       seqNum,
		Epoch:                        epoch,
		TransactionalID:              args["transactional_id"],
		TransactionState:             args["transaction_state"],
		TransactionMarker:            args["transaction_marker"],
		ControlBatchType:             args["control_batch_type"],
		ControlBatchVersion:          controlBatchVersion,
		ControlBatchCoordinatorEpoch: controlBatchCoordinatorEpoch,
		ControlBatchKey:              controlBatchKey,
		ControlBatchValue:            controlBatchValue,
		AggregateVersion:             aggregateVersion,
		EventType:                    args["event_type"],
		SchemaVersion:                schemaVersion,
		Metadata:                     args["metadata"],
	}

	if partition < 0 {
		partition = t.GetPartitionForMessage(*msg)
	}
	consumerRoute, routeErr := ch.parseConsumerRoute(args["consumer_route"], topicName, partition, clientCtx)
	if routeErr != nil {
		return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", routeErr)
	}
	if consumerRoute != nil {
		if err := ch.Cluster.RaftManager.GetFSM().ValidateConsumerMetadataMessages(types.MessageCommand{Topic: topicName, Partition: partition, ConsumerRoute: consumerRoute, Messages: []types.Message{*msg}}); err != nil {
			return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", err)
		}
	}
	p, err := t.GetPartition(partition)
	if err != nil {
		return fmt.Sprintf("ERROR: partition_not_found partition=%d", partition)
	}
	if clientCtx != nil && clientCtx.consumerMetadataFence != nil {
		if err := clientCtx.consumerMetadataFence(); err != nil {
			return fmt.Sprintf("ERROR: coordinator_not_available reason=%q", err)
		}
	} else if ch.Config.EnabledDistribution && ch.Cluster != nil {
		forwardCmd := cmd
		if _, explicitPartition := args["partition"]; !explicitPartition {
			forwardCmd = publishCommandWithPartition(cmd, partition)
		}
		if resp, forwarded, _ := ch.isPartitionLeaderAndForwardContext(requestCtx, topicName, partition, forwardCmd); forwarded {
			return resp
		}
	}

	// The partition owner must keep an open transaction stable from validation
	// through its local append. Coordinator-local calls already hold this lock;
	// forwarded calls acquire the destination broker's corresponding lock.
	releaseTransactionState := ch.lockTransactionPublishState(clientCtx, msg)
	defer releaseTransactionState()
	if errResp := ch.validateTransactionPublishMetadata(args, topicName, partition, msg); errResp != "" {
		return errResp
	}
	requiredTransactionRevision := uint64(0)
	if msg.TransactionalID != "" {
		tx, statusErr := ch.TxnManager.Status(msg.TransactionalID)
		if statusErr != nil {
			return fmt.Sprintf("ERROR: transaction_not_found transactional_id=%s", msg.TransactionalID)
		}
		requiredTransactionRevision = tx.Revision
	}

	if ch.Config.EnabledDistribution && ch.Cluster != nil {

		effectiveMinISR := t.PolicySnapshot().EffectiveMinInSyncReplicas(ch.Config.MinInSyncReplicas)
		requiredISR := 0
		if ackSelection.Mode == ackpolicy.All {
			requiredISR = effectiveMinISR
		}
		releaseWrite, releaseMutation, replicationSnapshot, err := ch.preparePartitionLeaderSnapshotContext(requestCtx, topicName, partition, p, requiredISR)
		if err != nil {
			if requestCtx.Err() != nil {
				return requestTimeoutOutcome(requestCtx, "not_accepted")
			}
			return ch.partitionPreparationErrorResponse(err)
		}
		ownershipSubmitted := false
		defer func() {
			if !ownershipSubmitted {
				releaseMutation()
				releaseWrite()
			}
		}()
		if err := validateConsumerRouteSnapshot(consumerRoute, replicationSnapshot); err != nil {
			return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", err)
		}
		if err := ch.Cluster.RaftManager.GetFSM().ValidateConsumerMetadataMessages(types.MessageCommand{Topic: topicName, Partition: partition, ConsumerRoute: consumerRoute, Messages: []types.Message{*msg}}); err != nil {
			return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", err)
		}
		if clientCtx != nil && clientCtx.consumerMetadataFence != nil {
			if err := clientCtx.consumerMetadataFence(); err != nil {
				return fmt.Sprintf("ERROR: coordinator_not_available reason=%q", err)
			}
		}
		if ch.replication == nil {
			return "ERROR: cluster_metadata_unavailable command=PUBLISH"
		}
		reservation, reserveErr := ch.replication.reserve(requestCtx, topicName, partition)
		if reserveErr != nil {
			if requestCtx.Err() != nil {
				return requestTimeoutOutcome(requestCtx, "not_accepted")
			}
			return ch.errorResponse(fmt.Sprintf("replication backpressure: %v", reserveErr))
		}
		submitted := false
		defer func() {
			if !submitted {
				reservation.release()
			}
		}()

		scope := "partition"
		messageData := types.MessageCommand{
			ConsumerRoute:               consumerRoute,
			Topic:                       topicName,
			Partition:                   partition,
			LifecycleEpoch:              t.LifecycleEpoch,
			RequiredTransactionRevision: requiredTransactionRevision,
			IsIdempotent:                effectiveIdempotent,
			SequenceScope:               scope,
			Messages:                    []types.Message{*msg},
			Acks:                        acks,
		}

		markLeaderOffsetsUnassigned(messageData.Messages)
		for i := range messageData.Messages {
			messageData.Messages[i].LeaderEpoch = int64(replicationSnapshot.LeaderEpoch)
		}
		// Duplicate producer sequences remain unassigned and must not be
		// replicated or committed again.
		if err := p.EnqueueBatchLeaderWithMode(messageData.Messages, effectiveIdempotent); err != nil {
			return ch.errorResponse(fmt.Sprintf("failed to append locally: %v", err))
		}
		appended := appendedLeaderMessages(messageData.Messages)
		if len(appended) == 0 {
			recovered, lastOffset, resolveErr := duplicateReplicationMessages(p, messageData.Messages)
			if resolveErr != nil {
				return ch.errorResponse(resolveErr.Error())
			}
			if ackSelection.Mode == ackpolicy.All {
				messageData.Messages = recovered
				result := make(chan error, 1)
				reservation.submit(partitionReplicationTask{
					topic:           topicName,
					partition:       partition,
					commitHWM:       lastOffset + 1,
					ackMode:         ackSelection.Mode,
					requiredISR:     requiredISR,
					command:         messageData,
					duplicate:       true,
					snapshot:        replicationSnapshot,
					partitionRef:    p,
					releaseMutation: releaseMutation,
					releaseWrite:    releaseWrite,
					result:          result,
				})
				submitted = true
				ownershipSubmitted = true
				select {
				case replicationErr := <-result:
					if replicationErr != nil {
						return ch.publishReplicationErrorResponse(requestCtx, lastOffset, replicationErr, messageData, replicationSnapshot, t)
					}
				case <-requestCtx.Done():
					return requestTimeoutOutcome(requestCtx, "unknown")
				}
			} else {
				reservation.release()
				submitted = true
			}
			ackResp = types.AckResponse{
				Status:        "OK",
				LastOffset:    lastOffset,
				ProducerEpoch: epoch,
				ProducerID:    producerID,
				SeqStart:      seqNum,
				SeqEnd:        seqNum,
			}
			goto Respond
		}

		messageData.Messages = appended
		assignedOffset := appended[len(appended)-1].Offset

		commitHWM := assignedOffset + 1
		var replicationResult chan error
		if ackSelection.Mode == ackpolicy.All {
			replicationResult = make(chan error, 1)
		}
		reservation.submit(partitionReplicationTask{
			topic:           topicName,
			partition:       partition,
			command:         messageData,
			commitHWM:       commitHWM,
			ackMode:         ackSelection.Mode,
			requiredISR:     requiredISR,
			snapshot:        replicationSnapshot,
			partitionRef:    p,
			releaseMutation: releaseMutation,
			releaseWrite:    releaseWrite,
			result:          replicationResult,
		})
		submitted = true
		ownershipSubmitted = true
		if replicationResult != nil {
			select {
			case replicationErr := <-replicationResult:
				if replicationErr != nil {
					return ch.publishReplicationErrorResponse(requestCtx, assignedOffset, replicationErr, messageData, replicationSnapshot, t)
				}
			case <-requestCtx.Done():
				return requestTimeoutOutcome(requestCtx, "unknown")
			}
		}
		ackResp = types.AckResponse{
			Status:        "OK",
			LastOffset:    assignedOffset,
			ProducerEpoch: epoch,
			ProducerID:    producerID,
			SeqStart:      seqNum,
			SeqEnd:        seqNum,
		}
		goto Respond
	} else { // stand-alone
		if ackSelection.Mode == ackpolicy.None {
			err = ch.TopicManager.PublishToPartition(topicName, partition, msg)
			if err != nil {
				util.Error("acks=0 publish failed (stand-alone): %v", err)
				return ch.errorResponse(fmt.Sprintf("acks=0 publish failed: %v", err))
			}
			return "OK"
		}
		if ackSelection.Mode == ackpolicy.All && t.PolicySnapshot().EffectiveMinInSyncReplicas(ch.Config.MinInSyncReplicas) > 1 {
			return "ERROR: insufficient_in_sync_replicas current=1"
		}
		standaloneMessages := []types.Message{*msg}
		markLeaderOffsetsUnassigned(standaloneMessages)
		appendStarted := time.Now()
		err = p.EnqueueBatchSyncWithMode(standaloneMessages, effectiveIdempotent)
		if err != nil {
			return ch.errorResponse(fmt.Sprintf("acks=1 publish failed: %v", err))
		}
		metrics.MessagesProcessed.Inc()
		metrics.LatencyHist.Observe(time.Since(appendStarted).Seconds())
		appended := appendedLeaderMessages(standaloneMessages)
		if len(appended) == 0 {
			lastOffset, resolveErr := duplicateAcknowledgementOffset(p, standaloneMessages)
			if resolveErr != nil {
				return ch.errorResponse(resolveErr.Error())
			}
			ackResp.LastOffset = lastOffset
		} else {
			ackResp.LastOffset = appended[len(appended)-1].Offset
		}
	}

	ackResp.Status = "OK"
	ackResp.ProducerEpoch = epoch
	ackResp.ProducerID = producerID
	ackResp.SeqStart = seqNum
	ackResp.SeqEnd = seqNum

Respond:
	if ch.isDistributed() {
		if leader := ch.Cluster.RaftManager.GetLeaderAddress(); leader != "" {
			ackResp.Leader = leader
		}
	}

	respBytes, err := json.Marshal(ackResp)
	if err != nil {
		util.Error("Failed to marshal response: %v", err)
		return "ERROR: marshal_ack_failed"
	}
	return string(respBytes)
}

func (ch *CommandHandler) lockTransactionPublishState(clientCtx *ClientContext, msg *types.Message) func() {
	if msg == nil || msg.TransactionalID == "" || msg.TransactionMarker != types.TransactionMarkerNone {
		return func() {}
	}
	if clientCtx != nil && clientCtx.transactionStateLockHeld {
		return func() {}
	}
	stateLock := ch.transactionStateLock(msg.TransactionalID)
	stateLock.Lock()
	return stateLock.Unlock
}

// publishCommandWithPartition preserves the client's complete command and only
// adds the broker-selected partition before the trailing message payload.
func publishCommandWithPartition(cmd string, partition int) string {
	messageIndex := strings.Index(cmd, "message=")
	if messageIndex < 0 {
		return strings.TrimSpace(cmd) + fmt.Sprintf(" partition=%d", partition)
	}
	prefix := strings.TrimRight(cmd[:messageIndex], " \t\r\n")
	suffix := cmd[messageIndex:]
	return prefix + fmt.Sprintf(" partition=%d ", partition) + suffix
}

func (ch *CommandHandler) waitForTopic(topicName string) *topic.Topic {
	t, _ := ch.waitForTopicContext(context.Background(), topicName)
	return t
}

func (ch *CommandHandler) waitForTopicContext(ctx context.Context, topicName string) (*topic.Topic, error) {
	t := ch.TopicManager.GetTopic(topicName)
	if t != nil {
		return t, nil
	}

	const maxRetries = 5
	const retryDelay = 100 * time.Millisecond
	util.Warn("Topic '%s' not found. Checking if creation is pending...", topicName)
	for i := 0; i < maxRetries; i++ {
		t = ch.TopicManager.GetTopic(topicName)
		if t != nil {
			return t, nil
		}
		if err := waitForContext(ctx, retryDelay); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (ch *CommandHandler) handleReplicateMessage(cmd string) string {
	// Format: REPLICATE_MESSAGE [internal_token=<token>] payload=<json_MessageCommand>
	idx := strings.Index(cmd, "payload=")
	if idx == -1 {
		return "ERROR: missing_payload command=REPLICATE_MESSAGE"
	}

	payload := cmd[idx+8:]
	var msgCmd types.MessageCommand
	if err := json.Unmarshal([]byte(payload), &msgCmd); err != nil {
		return fmt.Sprintf("ERROR: unmarshal_failed reason=%q", err.Error())
	}
	if msgCmd.ConsumerRoute != nil && msgCmd.ConsumerRoute.Transaction != nil {
		proof := msgCmd.ConsumerRoute.Transaction
		if response := ch.waitForReplicatedTransactionState([]types.Message{{TransactionalID: proof.ID, Epoch: proof.ProducerEpoch}}, proof.Revision, DefaultFSMApplyTimeout); response != "" {
			return response
		}
	}

	if errResp := ch.validateReplicaLeader(msgCmd); errResp != "" {
		return errResp
	}
	t := ch.TopicManager.GetTopic(msgCmd.Topic)
	if t == nil {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", msgCmd.Topic)
	}

	p, err := t.GetPartition(msgCmd.Partition)
	if err != nil {
		return fmt.Sprintf("ERROR: partition_not_found partition=%d", msgCmd.Partition)
	}
	if ch.isDistributed() {
		releaseWrite, prepareErr := ch.preparePartitionReplica(msgCmd.Topic, msgCmd.Partition, p, msgCmd.LeaderID, msgCmd.LeaderEpoch, msgCmd.CommitHWM)
		if prepareErr != nil {
			return ch.errorResponse(prepareErr.Error())
		}
		defer releaseWrite()
	}

	if len(msgCmd.Messages) == 0 && msgCmd.CommitHWM == nil {
		return "ERROR: empty_messages command=REPLICATE_MESSAGE"
	}
	if errResp := ch.waitForReplicatedTransactionState(msgCmd.Messages, msgCmd.RequiredTransactionRevision, DefaultFSMApplyTimeout); errResp != "" {
		return errResp
	}
	for i := range msgCmd.Messages {
		if int(msgCmd.Messages[i].LeaderEpoch) != msgCmd.LeaderEpoch {
			return fmt.Sprintf("ERROR: STALE_LEADER_EPOCH current=%d record=%d", msgCmd.LeaderEpoch, msgCmd.Messages[i].LeaderEpoch)
		}
		if t.PolicySnapshot().AggregateReplay {
			message := msgCmd.Messages[i]
			if message.Key == "" || message.AggregateVersion == 0 || message.EventID == "" || message.ProducerID == "" || message.SeqNum == 0 || message.PayloadDigest != aggregate.Digest(message.Payload) {
				return "ERROR: aggregate_identity_conflict"
			}
		}
		if errResp := ch.validateReplicatedTransactionMessage(msgCmd.Topic, msgCmd.Partition, &msgCmd.Messages[i]); errResp != "" {
			return errResp
		}
	}

	if len(msgCmd.Messages) > 0 {
		if injectedReplicaAppendSkip(msgCmd.Topic, msgCmd.Partition, msgCmd.Messages) {
			util.Warn("Injected one-shot replica append skip topic=%s partition=%d offset=%d", msgCmd.Topic, msgCmd.Partition, msgCmd.Messages[0].Offset)
			return fmt.Sprintf("OK leo=%d hwm=%d", p.NextOffset(), p.GetHWM())
		}
		if err := p.ReplicaAppendWithMode(msgCmd.Messages, msgCmd.IsIdempotent); err != nil {
			if errors.Is(err, topic.ErrReplicaOffsetGap) {
				return fmt.Sprintf("ERROR: replica_offset_gap reason=%q", err.Error())
			}
			if errors.Is(err, topic.ErrReplicaOffsetConflict) {
				return fmt.Sprintf("ERROR: replica_offset_conflict reason=%q", err.Error())
			}
			return fmt.Sprintf("ERROR: replica_append_failed reason=%q", err.Error())
		}
		if injectedReplicaAppendFailure(msgCmd.Topic, msgCmd.Partition, msgCmd.Messages) {
			return "ERROR: replica_index_failed reason=\"injected failure after durable replica append\""
		}
	}
	if msgCmd.CommitHWM != nil {
		if t.IsEventSourcing && ch.ESHandler != nil {
			if err := ch.ESHandler.PrepareCommittedIndex(msgCmd.Topic, msgCmd.Partition); err != nil {
				return fmt.Sprintf("ERROR: replica_index_prepare_failed reason=%q", err.Error())
			}
		}
		if err := p.ApplyReplicaHWM(*msgCmd.CommitHWM); err != nil {
			return fmt.Sprintf("ERROR: invalid_commit_watermark reason=%q", err.Error())
		}
		p.FlushOnAck()
		if t.IsEventSourcing && ch.ESHandler != nil {
			if err := ch.ESHandler.IndexCommittedToHWM(msgCmd.Topic, msgCmd.Partition, *msgCmd.CommitHWM); err != nil {
				return fmt.Sprintf("ERROR: replica_index_failed reason=%q", err.Error())
			}
		}
	}
	return fmt.Sprintf("OK leo=%d hwm=%d", p.NextOffset(), p.GetHWM())
}

// HandleBatchMessage processes PUBLISH of multiple messages.
func (ch *CommandHandler) HandleBatchMessage(data []byte, conn net.Conn, ctx ...*ClientContext) (response string, returnErr error) {
	var clientCtx *ClientContext
	if len(ctx) > 0 {
		clientCtx = ctx[0]
	}
	batch, err := util.DecodeBatchMessages(data)
	if err != nil {
		util.Error("Batch message decoding failed: %v", err)
		return fmt.Sprintf("ERROR: batch_decode_failed reason=%q", err.Error()), nil
	}
	if batch.Topic == config.ConsumerOffsetsTopicName {
		return fmt.Sprintf("ERROR: internal_topic_write_forbidden topic=%s", batch.Topic), nil
	}
	_, authResp := ch.authorizeBatchPublish(batch.Topic, clientCtx)
	if authResp != "" {
		return authResp, nil
	}
	requestCtx := clientCtx.RequestContext()
	releaseLifecycle, lockErr := ch.topicLifecycleGates.acquire(requestCtx, batch.Topic, false)
	if lockErr != nil {
		return "ERROR: request_cancelled", nil
	}
	if requestCtx.Err() != nil {
		releaseLifecycle()
		return "ERROR: request_cancelled", nil
	}
	defer releaseLifecycle()
	authorizedTopic := ch.TopicManager.GetTopic(batch.Topic)
	if authorizedTopic == nil {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", batch.Topic), nil
	}
	if authResp := ch.authorizeTopicWrite(authorizedTopic.PolicySnapshot(), clientCtx); authResp != "" {
		return fmt.Sprintf("%s topic=%s", authResp, batch.Topic), nil
	}
	if ch.TopicManager != nil && ch.TopicManager.IsTruncationPending(batch.Topic) {
		return fmt.Sprintf("ERROR: topic_lifecycle_pending topic=%s operation=truncate", batch.Topic), nil
	}

	acks := batch.Acks
	if acks == "" {
		acks = "1"
	}

	ackSelection, ackErr := ackpolicy.Parse(acks)
	if ackErr != nil {
		return fmt.Sprintf("ERROR: invalid_acks value=%s", acks), nil
	}
	acks = ackSelection.Requested
	defer func() {
		if clientCtx != nil && clientCtx.Internal {
			return
		}
		result := "success"
		if protocol.IsErrorResponse(response) || returnErr != nil {
			result = "failure"
		}
		metrics.PublishAcknowledgements.WithLabelValues(string(ackSelection.Mode), result).Inc()
	}()

	var respAck types.AckResponse
	var lastMsg *types.Message
	var lastOffset uint64
	if ch.Config.EnabledDistribution && ch.Cluster != nil {
		t := authorizedTopic
		if !ch.Cluster.IsAuthorized(batch.Topic, batch.Partition) {
			const maxRetries = 3
			const retryDelay = 200 * time.Millisecond
			var lastErr error

			for i := 0; i < maxRetries; i++ {
				if requestCtx.Err() != nil {
					return requestTimeoutOutcome(requestCtx, "not_accepted"), nil
				}
				util.Debug("Not Partition leader, forwarding BATCH (Attempt %d/%d)", i+1, maxRetries)
				resp, forwardErr := ch.Cluster.Router.ForwardDataToPartitionLeaderContext(requestCtx, batch.Topic, batch.Partition, data)
				if forwardErr == nil {
					return resp, nil
				}
				if requestCtx.Err() != nil {
					return requestTimeoutOutcome(requestCtx, "unknown"), nil
				}

				util.Debug("Failed to forward batch to Partition leader: %v", forwardErr)

				if i < maxRetries-1 {
					if err := waitForContext(requestCtx, retryDelay); err != nil {
						return requestTimeoutOutcome(requestCtx, "unknown"), nil
					}
				}
				lastErr = forwardErr
			}

			return ch.errorResponse(fmt.Sprintf("failed to forward BATCH to partition leader after %d attempts: %v", maxRetries, lastErr)), nil
		}

		util.Debug("Processing BATCH locally as Partition leader for %s:%d", batch.Topic, batch.Partition)

		p, err := t.GetPartition(batch.Partition)
		if err != nil {
			util.Error("Batch process failed: partition %d not found in topic %s", batch.Partition, batch.Topic)
			return fmt.Sprintf("ERROR: partition_not_found partition=%d", batch.Partition), nil
		}

		if len(batch.Messages) == 0 {
			return ch.errorResponse("empty batch messages"), nil
		}

		effectiveIdempotent := batch.IsIdempotent || ch.Config.EnableIdempotence || t.IsIdempotent
		if effectiveIdempotent && !ackSelection.SupportsIdempotence() {
			return "ERROR: invalid_acks reason=\"idempotent publish requires acks=all or acks=-1\"", nil
		}
		scope := "partition"

		effectiveMinISR := t.PolicySnapshot().EffectiveMinInSyncReplicas(ch.Config.MinInSyncReplicas)
		if err := ch.Cluster.RaftManager.GetFSM().ValidateConsumerMetadataMessages(types.MessageCommand{Topic: batch.Topic, Partition: batch.Partition, Messages: batch.Messages}); err != nil {
			return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", err), nil
		}
		requiredISR := 0
		if ackSelection.Mode == ackpolicy.All {
			requiredISR = effectiveMinISR
		}
		releaseWrite, releaseMutation, replicationSnapshot, err := ch.preparePartitionLeaderSnapshotContext(requestCtx, batch.Topic, batch.Partition, p, requiredISR)
		if err != nil {
			if requestCtx.Err() != nil {
				return requestTimeoutOutcome(requestCtx, "not_accepted"), nil
			}
			return ch.partitionPreparationErrorResponse(err), nil
		}
		ownershipSubmitted := false
		defer func() {
			if !ownershipSubmitted {
				releaseMutation()
				releaseWrite()
			}
		}()
		if ch.replication == nil {
			return "ERROR: cluster_metadata_unavailable command=BATCH", nil
		}
		reservation, reserveErr := ch.replication.reserve(requestCtx, batch.Topic, batch.Partition)
		if reserveErr != nil {
			if requestCtx.Err() != nil {
				return requestTimeoutOutcome(requestCtx, "not_accepted"), nil
			}
			return ch.errorResponse(fmt.Sprintf("replication backpressure: %v", reserveErr)), nil
		}
		submitted := false
		defer func() {
			if !submitted {
				reservation.release()
			}
		}()

		markLeaderOffsetsUnassigned(batch.Messages)
		for i := range batch.Messages {
			batch.Messages[i].LeaderEpoch = int64(replicationSnapshot.LeaderEpoch)
		}
		// Duplicate producer sequences remain unassigned and are acknowledged
		// without another replication round.
		if err := p.EnqueueBatchLeaderWithMode(batch.Messages, effectiveIdempotent); err != nil {
			return ch.errorResponse(fmt.Sprintf("failed to append batch locally: %v", err)), nil
		}
		appended := appendedLeaderMessages(batch.Messages)
		if len(appended) == 0 {
			recovered, duplicateOffset, resolveErr := duplicateReplicationMessages(p, batch.Messages)
			lastOffset, err = duplicateOffset, resolveErr
			if err != nil {
				return ch.errorResponse(err.Error()), nil
			}
			if ackSelection.Mode == ackpolicy.All {
				msgCmd := types.MessageCommand{
					Topic:          batch.Topic,
					Partition:      batch.Partition,
					LifecycleEpoch: t.LifecycleEpoch,
					IsIdempotent:   effectiveIdempotent,
					SequenceScope:  scope,
					Messages:       recovered,
					Acks:           acks,
				}
				result := make(chan error, 1)
				reservation.submit(partitionReplicationTask{
					topic:           batch.Topic,
					partition:       batch.Partition,
					commitHWM:       lastOffset + 1,
					ackMode:         ackSelection.Mode,
					requiredISR:     requiredISR,
					command:         msgCmd,
					duplicate:       true,
					snapshot:        replicationSnapshot,
					partitionRef:    p,
					releaseMutation: releaseMutation,
					releaseWrite:    releaseWrite,
					result:          result,
				})
				submitted = true
				ownershipSubmitted = true
				select {
				case replicationErr := <-result:
					if replicationErr != nil {
						return ch.publishReplicationErrorResponse(requestCtx, lastOffset, replicationErr, msgCmd, replicationSnapshot, t), nil
					}
				case <-requestCtx.Done():
					return requestTimeoutOutcome(requestCtx, "unknown"), nil
				}
			} else {
				reservation.release()
				submitted = true
			}
			respAck = types.AckResponse{
				Status:        "OK",
				LastOffset:    lastOffset,
				SeqStart:      batch.Messages[0].SeqNum,
				SeqEnd:        batch.Messages[len(batch.Messages)-1].SeqNum,
				ProducerID:    batch.Messages[len(batch.Messages)-1].ProducerID,
				ProducerEpoch: batch.Messages[len(batch.Messages)-1].Epoch,
			}
			goto Respond
		}

		lastOffset = appended[len(appended)-1].Offset

		msgCmd := types.MessageCommand{
			Topic:          batch.Topic,
			Partition:      batch.Partition,
			LifecycleEpoch: t.LifecycleEpoch,
			IsIdempotent:   effectiveIdempotent,
			SequenceScope:  scope,
			Messages:       appended,
			Acks:           acks,
		}

		commitHWM := lastOffset + 1
		var replicationResult chan error
		if ackSelection.Mode == ackpolicy.All {
			replicationResult = make(chan error, 1)
		}
		reservation.submit(partitionReplicationTask{
			topic:           batch.Topic,
			partition:       batch.Partition,
			command:         msgCmd,
			commitHWM:       commitHWM,
			ackMode:         ackSelection.Mode,
			requiredISR:     requiredISR,
			snapshot:        replicationSnapshot,
			partitionRef:    p,
			releaseMutation: releaseMutation,
			releaseWrite:    releaseWrite,
			result:          replicationResult,
		})
		submitted = true
		ownershipSubmitted = true
		if replicationResult != nil {
			select {
			case replicationErr := <-replicationResult:
				if replicationErr != nil {
					return ch.publishReplicationErrorResponse(requestCtx, lastOffset, replicationErr, msgCmd, replicationSnapshot, t), nil
				}
			case <-requestCtx.Done():
				return requestTimeoutOutcome(requestCtx, "unknown"), nil
			}
		}

		respAck = types.AckResponse{
			Status:        "OK",
			LastOffset:    lastOffset,
			SeqStart:      batch.Messages[0].SeqNum,
			SeqEnd:        batch.Messages[len(batch.Messages)-1].SeqNum,
			ProducerID:    batch.Messages[len(batch.Messages)-1].ProducerID,
			ProducerEpoch: batch.Messages[len(batch.Messages)-1].Epoch,
		}
		goto Respond
	}

	// stand-alone
	{
		t := authorizedTopic
		p, err := t.GetPartition(batch.Partition)
		if err != nil {
			return fmt.Sprintf("ERROR: partition_not_found partition=%d", batch.Partition), nil
		}

		effectiveIdempotent := batch.IsIdempotent || ch.Config.EnableIdempotence || t.IsIdempotent
		if effectiveIdempotent && !ackSelection.SupportsIdempotence() {
			return "ERROR: invalid_acks reason=\"idempotent publish requires acks=all or acks=-1\"", nil
		}
		if ackSelection.Mode == ackpolicy.None {
			err = p.EnqueueBatch(batch.Messages)
			if err != nil {
				util.Error("acks=0 batch publish failed (stand-alone): %v", err)
				return ch.errorResponse(fmt.Sprintf("acks=0 batch publish failed: %v", err)), nil
			}
			return "OK", nil
		}
		if ackSelection.Mode == ackpolicy.All && t.PolicySnapshot().EffectiveMinInSyncReplicas(ch.Config.MinInSyncReplicas) > 1 {
			return "ERROR: insufficient_in_sync_replicas current=1", nil
		}
		markLeaderOffsetsUnassigned(batch.Messages)
		err = p.EnqueueBatchSyncWithMode(batch.Messages, effectiveIdempotent)
		if err != nil {
			return ch.errorResponse(fmt.Sprintf("acks=1 batch publish failed: %v", err)), err
		}

		if len(batch.Messages) > 0 {
			lastMsg = &batch.Messages[len(batch.Messages)-1]
		} else {
			return ch.errorResponse("empty batch messages"), nil
		}

		appended := appendedLeaderMessages(batch.Messages)
		if len(appended) == 0 {
			lastOffset, err = duplicateAcknowledgementOffset(p, batch.Messages)
			if err != nil {
				return ch.errorResponse(err.Error()), nil
			}
		} else {
			lastOffset = appended[len(appended)-1].Offset
		}
		respAck = types.AckResponse{
			Status:        "OK",
			LastOffset:    lastOffset,
			SeqStart:      batch.Messages[0].SeqNum,
			SeqEnd:        lastMsg.SeqNum,
			ProducerID:    lastMsg.ProducerID,
			ProducerEpoch: lastMsg.Epoch,
		}
	}

Respond:
	if ch.isDistributed() {
		if leader := ch.Cluster.RaftManager.GetLeaderAddress(); leader != "" {
			respAck.Leader = leader
		}
	}

	ackBytes, err := json.Marshal(respAck)
	if err != nil {
		util.Error("Failed to marshal AckResponse: %v", err)
		return "ERROR: marshal_ack_failed", nil
	}

	responseStr := string(ackBytes)
	util.Debug("Broker Sending Batch Ack (Topic: %s): %s", batch.Topic, responseStr)
	return responseStr, nil
}

func parseControlBatchVersion(value string) (int16, string) {
	if value == "" {
		return 0, ""
	}
	parsed, err := strconv.ParseInt(value, 10, 16)
	if err != nil {
		return 0, fmt.Sprintf("ERROR: invalid_control_batch_version reason=%q", err.Error())
	}
	return int16(parsed), ""
}

func parseControlBatchCoordinatorEpoch(value string) (int64, string) {
	if value == "" {
		return 0, ""
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Sprintf("ERROR: invalid_control_batch_coordinator_epoch reason=%q", err.Error())
	}
	return parsed, ""
}

func parseControlBatchBytes(value, field string) ([]byte, string) {
	if value == "" {
		return nil, ""
	}
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, fmt.Sprintf("ERROR: invalid_control_batch_bytes field=%s reason=%q", field, err.Error())
	}
	return decoded, ""
}
