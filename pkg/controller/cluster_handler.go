package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"time"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	replicationFSM "github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"

	"github.com/google/uuid"
	"github.com/hashicorp/raft"
)

const DefaultFSMApplyTimeout = 5 * time.Second
const groupRecoveryMonitorInterval = 500 * time.Millisecond

var errPartitionPreparationPending = errors.New("partition recovery pending")

type raftApplyOutcome uint8

const (
	raftApplyNotAccepted raftApplyOutcome = iota
	raftApplyRejected
	raftApplyApplied
	raftApplyUnknown
)

func (outcome raftApplyOutcome) rollbackSafe() bool {
	return outcome == raftApplyNotAccepted || outcome == raftApplyRejected
}

func (outcome raftApplyOutcome) wireValue() string {
	switch outcome {
	case raftApplyNotAccepted:
		return "not_accepted"
	case raftApplyRejected:
		return "rejected"
	case raftApplyApplied:
		return "applied"
	default:
		return "unknown"
	}
}

type partitionLeadershipFence struct {
	leader string
	epoch  int
}

func backoffDelay(attempt int, base time.Duration) time.Duration {
	if attempt > 30 {
		attempt = 30
	}
	delay := base * time.Duration(1<<uint(attempt))
	if delay > 5*time.Second {
		delay = 5 * time.Second
	}
	// Add jitter: ±25%
	// #nosec G404 -- reconnect jitter is not security-sensitive randomness.
	jitter := time.Duration(rand.Int63n(int64(delay)/2)) - delay/4
	return delay + jitter
}

// isDistributed returns true if the broker is running in distributed cluster mode.
func (ch *CommandHandler) isDistributed() bool {
	return ch != nil && ch.Config != nil && ch.Config.EnabledDistribution && ch.Cluster != nil && ch.Cluster.RaftManager != nil
}

// hasRouter returns true if distributed mode is enabled with a working router.
func (ch *CommandHandler) hasRouter() bool {
	return ch != nil && ch.Config != nil && ch.Config.EnabledDistribution && ch.Cluster != nil && ch.Cluster.Router != nil
}

func (ch *CommandHandler) ProcessCommand(cmd string) string {
	ctx := NewInternalClientContext("default-group", 0)
	return ch.HandleCommand(strings.TrimSpace(cmd), ctx)
}

func (ch *CommandHandler) isAuthorizedForPartition(topic string, partition int) bool {
	if !ch.Config.EnabledDistribution || ch.Cluster == nil {
		return true
	}
	return ch.Cluster.IsAuthorized(topic, partition)
}

func waitForContext(ctx context.Context, delay time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// isLeaderAndForward checks if the current node is the cluster leader
func (ch *CommandHandler) isLeaderAndForward(cmd string) (string, bool, error) {
	return ch.isLeaderAndForwardContext(context.Background(), cmd)
}

func (ch *CommandHandler) isLeaderAndForwardContext(ctx context.Context, cmd string) (string, bool, error) {
	if !ch.isDistributed() {
		return "", false, nil
	}

	const maxRetries = 5

	for i := 0; i < maxRetries; i++ {
		if ch.Cluster.RaftManager.GetLeaderAddress() != "" {
			break
		}
		if i == maxRetries-1 {
			return "ERROR: no_raft_leader", true, fmt.Errorf("no leader elected")
		}
		util.Debug("Waiting for Raft leader to be elected... (attempt %d/%d)", i+1, maxRetries)
		if err := waitForContext(ctx, backoffDelay(i, 100*time.Millisecond)); err != nil {
			return "ERROR: request_cancelled", true, err
		}
	}

	if !ch.Cluster.RaftManager.IsLeader() {
		if ch.Cluster.Router == nil {
			return "ERROR: router_not_available", true, nil
		}

		var lastErr error
		for i := 0; i < maxRetries; i++ {
			resp, err := ch.Cluster.Router.ForwardToLeader(cmd)
			if err == nil {
				return resp, true, nil
			}
			lastErr = err
			util.Debug("Retrying forward to leader (Target Leader %s)... attempt %d: %v", ch.Cluster.RaftManager.GetLeaderAddress(), i+1, err)
			if i < maxRetries-1 {
				if err := waitForContext(ctx, backoffDelay(i, 100*time.Millisecond)); err != nil {
					return "ERROR: request_cancelled", true, err
				}
			}
		}
		leaderAddr := ch.Cluster.RaftManager.GetLeaderAddress()
		return fmt.Sprintf("ERROR: forward_to_leader_failed leader=%s reason=%q", leaderAddr, lastErr.Error()), true, nil
	}
	return "", false, nil
}

// AdvertisedAddr holds the external-facing address for a coordinator broker.
type AdvertisedAddr struct {
	Host string
	Port int
}

type coordCacheEntry struct {
	addr    AdvertisedAddr
	updated time.Time
}

const coordCacheTTL = 30 * time.Second
const coordinatorUnavailableResponse = "ERROR: coordinator_not_available"

// IsGroupCoordinator is the strict ownership check used by session expiration.
// Discovery failures return false so multiple brokers cannot expire the same
// group while the coordinator ring is unavailable.
func (ch *CommandHandler) IsGroupCoordinator(groupName string) bool {
	if ch.consumerReadinessError() != nil {
		return false
	}
	if !ch.isDistributed() {
		return true
	}
	if !ch.hasRouter() {
		return false
	}
	id, _, partition, epoch, err := ch.Cluster.Router.FindCoordinatorWithEpoch(groupName)
	if err != nil || id != ch.Cluster.Router.BrokerID() {
		return false
	}
	if err := ch.ensureGroupRecovery(partition, epoch); err != nil {
		return false
	}
	return ch.validateRecoveredCoordinatorRoute(groupName, partition, epoch) == nil
}

// ResolveGroupCoordinator reports whether this broker is the current group
// coordinator. Exporter observation uses the error to fail closed instead of
// presenting a non-authoritative local snapshot.
func (ch *CommandHandler) ResolveGroupCoordinator(groupName string) (bool, error) {
	resolved, err := ch.ResolveGroupCoordinators([]string{groupName})
	if err != nil {
		return false, err
	}
	owned, ok := resolved[groupName]
	if !ok {
		return false, fmt.Errorf("coordinator result missing for group %q", groupName)
	}
	return owned, nil
}

// ResolveGroupCoordinators resolves scrape-time ownership from one validated
// control-plane snapshot. Distributed observation fails closed when this
// broker cannot currently resolve a Raft leader, even if its local FSM still
// contains an older active-broker view.
func (ch *CommandHandler) ResolveGroupCoordinators(groupNames []string) (map[string]bool, error) {
	if err := ch.consumerReadinessError(); err != nil {
		return nil, err
	}
	resolved := make(map[string]bool, len(groupNames))
	if ch == nil || ch.Config == nil || !ch.Config.EnabledDistribution {
		for _, groupName := range groupNames {
			resolved[groupName] = true
		}
		return resolved, nil
	}
	if ch.Cluster == nil || ch.Cluster.RaftManager == nil {
		return nil, fmt.Errorf("raft manager unavailable")
	}
	if ch.Cluster.Router == nil {
		return nil, fmt.Errorf("coordinator router unavailable")
	}
	if ch.Cluster.RaftManager.GetLeaderAddress() == "" {
		return nil, fmt.Errorf("cluster leader unavailable")
	}
	owners, err := ch.Cluster.Router.FindCoordinatorOwners(groupNames)
	if err != nil {
		return nil, err
	}
	localID := ch.Cluster.Router.BrokerID()
	localGroups := make([]string, 0, len(groupNames))
	for _, groupName := range groupNames {
		ownerID, ok := owners[groupName]
		if !ok {
			return nil, fmt.Errorf("coordinator result missing for group %q", groupName)
		}
		resolved[groupName] = ownerID == localID
		if resolved[groupName] {
			localGroups = append(localGroups, groupName)
		}
	}
	for _, groupName := range localGroups {
		if ch.Coordinator == nil {
			continue
		}
		ownerID, _, partition, epoch, recoveryErr := ch.Cluster.Router.FindCoordinatorWithEpoch(groupName)
		if recoveryErr != nil {
			return nil, fmt.Errorf("check coordinator recovery fence for group %q: %w", groupName, recoveryErr)
		}
		if ownerID != localID {
			return nil, fmt.Errorf("coordinator ownership changed while observing group %q", groupName)
		}
		recovered := ch.consumerOwnershipRecovered(partition, epoch)
		if !recovered {
			return nil, fmt.Errorf("consumer metadata recovery pending for group %q", groupName)
		}
		if err := ch.validateRecoveredCoordinatorRoute(groupName, partition, epoch); err != nil {
			return nil, err
		}
	}
	return resolved, nil
}

// ExpireGroupMembers durably removes timed-out members through the owning
// offsets-partition leader. The lifecycle snapshot append is the commit point.
func (ch *CommandHandler) ExpireGroupMembers(groupName string, generation int, memberIDs []string) error {
	if ch == nil || ch.Coordinator == nil {
		return fmt.Errorf("coordinator not available")
	}
	if !ch.isDistributed() {
		return ch.Coordinator.ExpireConsumers(groupName, generation, memberIDs)
	}
	return ch.Coordinator.ExpireConsumers(groupName, generation, memberIDs)
}

// checkCoordinator checks if this broker is the coordinator for the given group.
// Returns (addr, false) if another broker is coordinator, or (_, true) if we are.
func (ch *CommandHandler) checkCoordinator(groupName string) (AdvertisedAddr, bool, error) {
	return ch.checkCoordinatorKey(groupName, fmt.Sprintf("FIND_COORDINATOR group=%s", groupName))
}

func (ch *CommandHandler) checkTransactionCoordinator(txnID string) (AdvertisedAddr, bool, error) {
	if !ch.hasRouter() {
		return AdvertisedAddr{}, true, nil
	}
	id, raftAddr, _, err := ch.Cluster.Router.FindTransactionCoordinator(txnID)
	if err != nil {
		return AdvertisedAddr{}, false, fmt.Errorf("coordinator unavailable: %w", err)
	}
	return ch.checkResolvedCoordinator(id, raftAddr, fmt.Sprintf("FIND_COORDINATOR transactional_id=%s", txnID), func(req string) (string, error) {
		return ch.Cluster.Router.ForwardToTransactionCoordinator(txnID, req)
	})
}

func (ch *CommandHandler) checkCoordinatorKey(coordKey string, findCmd string) (AdvertisedAddr, bool, error) {
	if !ch.hasRouter() {
		return AdvertisedAddr{}, true, nil
	}
	id, raftAddr, partition, epoch, err := ch.Cluster.Router.FindCoordinatorWithEpoch(coordKey)
	if err != nil {
		return AdvertisedAddr{}, false, fmt.Errorf("coordinator unavailable: %w", err)
	}
	addr, isCoordinator, resolveErr := ch.checkResolvedCoordinator(id, raftAddr, findCmd, func(req string) (string, error) {
		return ch.Cluster.Router.ForwardToCoordinator(coordKey, req)
	})
	if resolveErr != nil || !isCoordinator || ch.Coordinator == nil {
		return addr, isCoordinator, resolveErr
	}
	if err := ch.ensureGroupRecovery(partition, epoch); err != nil {
		if err == coordinator.ErrConsumerMetadataRecovering {
			return AdvertisedAddr{}, false, err
		}
		return AdvertisedAddr{}, false, fmt.Errorf("reload coordinator state: %w", err)
	}
	if err := ch.validateRecoveredCoordinatorRoute(coordKey, partition, epoch); err != nil {
		return AdvertisedAddr{}, false, err
	}
	return addr, true, nil
}

func (ch *CommandHandler) validateRecoveredCoordinatorRoute(coordKey string, expectedPartition uint64, expectedEpoch int) error {
	id, _, partition, epoch, err := ch.Cluster.Router.FindCoordinatorWithEpoch(coordKey)
	if err != nil {
		return fmt.Errorf("revalidate coordinator ownership: %w", err)
	}
	localID := ch.Cluster.Router.BrokerID()
	if id != localID || partition != expectedPartition || epoch != expectedEpoch {
		return fmt.Errorf(
			"coordinator ownership changed during recovery: group=%s owner=%s partition=%d epoch=%d expected_owner=%s expected_partition=%d expected_epoch=%d",
			coordKey, id, partition, epoch, localID, expectedPartition, expectedEpoch,
		)
	}
	return nil
}

// ensureGroupRecovery restores durable consumer metadata for a coordinator
// request without holding the observation fence during disk I/O.
func (ch *CommandHandler) ensureGroupRecovery(partition uint64, epoch int) error {
	if ch.Coordinator == nil {
		return fmt.Errorf("coordinator unavailable")
	}
	if err := ch.consumerReadinessError(); err != nil {
		return err
	}
	recovered := ch.consumerOwnershipRecovered(partition, epoch)
	if recovered {
		return nil
	}
	if ch.Cluster.RaftManager.GetFSM().ConsumerMetadataRoutingEnabled() || ch.legacyConsumerRecoveryRequired() {
		// The monitor performs owned recovery outside ordinary admission. A
		// request cannot drain the admission lease it is currently holding.
		// Report the existing pre-admission recovery code so callers can retry
		// the same membership/request without treating it as an absent owner.
		return coordinator.ErrConsumerMetadataRecovering
	}

	ch.groupRecoveryReloadMu.Lock()
	defer ch.groupRecoveryReloadMu.Unlock()
	if err := ch.consumerReadinessError(); err != nil {
		return err
	}
	ch.groupRecoveryMu.Lock()
	recovered = ch.groupRecoveryEpoch[partition] == epoch
	ch.groupRecoveryMu.Unlock()
	if recovered {
		return nil
	}
	// The internal topic is broker-owned and permanently compacted. Replay the
	// complete compacted view so replacing c.groups stays atomic across group
	// partitions; a partition-scoped scan would require a separate merge fence.
	if err := ch.Coordinator.ReloadDistributedConsumerMetadata(); err != nil {
		return err
	}
	epochs, err := ch.localGroupRecoveryEpochs()
	if err != nil {
		return err
	}
	if epochs[partition] != epoch {
		return fmt.Errorf("consumer metadata ownership changed during recovery: partition=%d", partition)
	}
	ch.groupRecoveryMu.Lock()
	ch.groupRecoveryEpoch = epochs
	ch.groupRecoveryMu.Unlock()
	return nil
}

// StartGroupRecoveryMonitor restores consumer metadata when this broker gains
// ownership of an offsets partition. Recovery is tied to topology changes so
// request and metrics paths never need to scan the durable metadata log.
func (ch *CommandHandler) StartGroupRecoveryMonitor(ctx context.Context) error {
	if ch == nil || !ch.isDistributed() || ch.Coordinator == nil || !ch.hasRouter() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, finish, err := ch.beginMonitor(ctx, "consumer-recovery")
	if err != nil {
		return err
	}
	// Reconcile synchronously before the public listener starts. The ownership
	// baseline is captured before startup replay, so an ownership change during
	// that replay cannot be mistaken for already recovered state.
	if err := ch.refreshLocalGroupRecoveryContext(ctx); err != nil {
		finish()
		return err
	}
	if err := ch.startConsumerHistoryMonitor(ctx); err != nil {
		finish()
		return err
	}
	go func() {
		defer finish()
		ticker := time.NewTicker(groupRecoveryMonitorInterval)
		defer ticker.Stop()
		lastFailure := ""
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := ch.refreshLocalGroupRecoveryContext(ctx); err != nil {
					if err.Error() != lastFailure {
						util.Warn("Consumer metadata ownership recovery pending: %v", err)
						lastFailure = err.Error()
					}
					continue
				}
				lastFailure = ""
			}
		}
	}()
	return nil
}

// CaptureGroupRecoveryOwnership records the ownership baseline that the next
// successful durable replay covers. Call it before startup metadata recovery.
func (ch *CommandHandler) CaptureGroupRecoveryOwnership() error {
	epochs, err := ch.localGroupRecoveryEpochs()
	if err != nil {
		return err
	}
	ch.groupRecoveryMu.Lock()
	ch.groupRecoveryEpoch = epochs
	ch.groupRecoveryMu.Unlock()
	return nil
}

// refreshLocalGroupRecovery reloads durable consumer metadata after this
// broker acquires an offsets partition at a new leader epoch.
func (ch *CommandHandler) refreshLocalGroupRecovery() error {
	return ch.refreshLocalGroupRecoveryContext(context.Background())
}

// refreshLocalGroupRecoveryContext reconciles startup/restore requirements and
// changed ownership outside request admission, which cannot acquire that lease.
func (ch *CommandHandler) refreshLocalGroupRecoveryContext(ctx context.Context) error {
	if err := ch.ReconstructConsumerBootstrapTickets(); err != nil {
		return err
	}
	if ch.Coordinator != nil && ch.Coordinator.ConsumerRecoveryRequirement().Pending() {
		return ch.RecoverDistributedConsumerMetadata(ctx)
	}
	if err := ch.consumerReadinessError(); err != nil {
		return err
	}
	if ch.Cluster.RaftManager.GetFSM().ConsumerMetadataRoutingEnabled() || ch.legacyConsumerRecoveryRequired() {
		epochs, err := ch.localGroupRecoveryEpochs()
		if err != nil {
			return err
		}
		for partition, epoch := range epochs {
			if !ch.consumerOwnershipRecovered(partition, epoch) {
				return ch.recoverDistributedConsumerMetadata(ctx, true)
			}
		}
		return nil
	}
	ch.groupRecoveryReloadMu.Lock()
	defer ch.groupRecoveryReloadMu.Unlock()

	epochs, err := ch.localGroupRecoveryEpochs()
	if err != nil {
		return err
	}
	recoveryRequired := false
	ch.groupRecoveryMu.Lock()
	for partition, epoch := range epochs {
		if ch.groupRecoveryEpoch[partition] != epoch {
			recoveryRequired = true
			break
		}
	}
	if !recoveryRequired {
		ch.groupRecoveryEpoch = epochs
		ch.groupRecoveryMu.Unlock()
		return nil
	}
	ch.groupRecoveryMu.Unlock()
	if err := ch.Coordinator.ReloadDistributedConsumerMetadata(); err != nil {
		return err
	}
	confirmed, err := ch.localGroupRecoveryEpochs()
	if err != nil {
		return err
	}
	for partition, epoch := range epochs {
		if confirmed[partition] != epoch {
			return fmt.Errorf("consumer metadata ownership changed during recovery: partition=%d", partition)
		}
	}
	ch.groupRecoveryMu.Lock()
	ch.groupRecoveryEpoch = confirmed
	ch.groupRecoveryMu.Unlock()
	return nil
}

// localGroupRecoveryEpochs returns the offsets partitions currently owned by
// this broker and the leader epoch that fences each ownership term.
func (ch *CommandHandler) localGroupRecoveryEpochs() (map[uint64]int, error) {
	if ch == nil || ch.Cluster == nil || ch.Cluster.RaftManager == nil {
		return nil, fmt.Errorf("raft manager unavailable")
	}
	if ch.Cluster.Router == nil {
		return nil, fmt.Errorf("coordinator router unavailable")
	}
	fsmRef := ch.Cluster.RaftManager.GetFSM()
	if fsmRef == nil {
		return nil, fmt.Errorf("broker state unavailable")
	}
	localID := ch.Cluster.Router.BrokerID()
	prefix := config.ConsumerOffsetsTopicName + "-"
	epochs := make(map[uint64]int)
	for _, key := range fsmRef.GetAllPartitionKeys() {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		partition, err := strconv.ParseUint(strings.TrimPrefix(key, prefix), 10, 64)
		if err != nil {
			continue
		}
		metadata := fsmRef.GetPartitionMetadata(key)
		if metadata != nil && metadata.Leader == localID && metadata.LeaderEpoch > 0 {
			epochs[partition] = metadata.LeaderEpoch
		}
	}
	return epochs, nil
}

func (ch *CommandHandler) checkResolvedCoordinator(id, raftAddr, findCmd string, forward func(string) (string, error)) (AdvertisedAddr, bool, error) {
	if id == ch.Cluster.Router.BrokerID() {
		return AdvertisedAddr{}, true, nil
	}

	ch.coordCacheMu.RLock()
	if cached, ok := ch.coordCache[id]; ok && time.Since(cached.updated) < coordCacheTTL {
		ch.coordCacheMu.RUnlock()
		return cached.addr, false, nil
	}
	ch.coordCacheMu.RUnlock()

	if fsm := ch.Cluster.RaftManager.GetFSM(); fsm != nil {
		if broker := fsm.GetBroker(id); broker != nil && broker.ClientAddr != "" {
			if host, portStr, splitErr := net.SplitHostPort(broker.ClientAddr); splitErr == nil {
				if port, scanErr := strconv.Atoi(portStr); scanErr == nil && host != "" && port > 0 {
					addr := AdvertisedAddr{Host: host, Port: port}
					ch.coordCacheMu.Lock()
					ch.coordCache[id] = coordCacheEntry{addr: addr, updated: time.Now()}
					ch.coordCacheMu.Unlock()
					return addr, false, nil
				}
			}
		}
	}

	resp, fwdErr := forward(findCmd)
	if fwdErr == nil && strings.HasPrefix(resp, "OK") {
		host, port := "", 0
		for _, part := range strings.Fields(resp) {
			if strings.HasPrefix(part, "host=") {
				host = strings.TrimPrefix(part, "host=")
			} else if strings.HasPrefix(part, "port=") {
				_, _ = fmt.Sscanf(part, "port=%d", &port)
			}
		}
		if host != "" && port > 0 {
			addr := AdvertisedAddr{Host: host, Port: port}
			ch.coordCacheMu.Lock()
			ch.coordCache[id] = coordCacheEntry{addr: addr, updated: time.Now()}
			ch.coordCacheMu.Unlock()
			return addr, false, nil
		}
	}

	host := ch.Config.AdvertisedClientHost
	if host == "" {
		host, _, _ = net.SplitHostPort(raftAddr)
	}
	if host == "" {
		host = "localhost"
	}
	return AdvertisedAddr{Host: host, Port: ch.Cluster.Router.ClientPort()}, false, nil
}

// notCoordinatorResponse builds the NOT_COORDINATOR error response.
func notCoordinatorResponse(addr AdvertisedAddr) string {
	return fmt.Sprintf("ERROR: NOT_COORDINATOR host=%s port=%d", addr.Host, addr.Port)
}

func (ch *CommandHandler) isPartitionLeaderAndForward(topic string, partition int, cmd string) (string, bool, error) {
	return ch.isPartitionLeaderAndForwardContext(context.Background(), topic, partition, cmd)
}

func (ch *CommandHandler) isPartitionLeaderAndForwardContext(ctx context.Context, topic string, partition int, cmd string) (string, bool, error) {
	if !ch.hasRouter() {
		return "", false, nil
	}

	// Fast-path: Check if we are already the owner
	if ch.Cluster.IsAuthorized(topic, partition) {
		return "", false, nil
	}

	const maxRetries = 3

	var lastErr error
	for i := 0; i < maxRetries; i++ {
		resp, err := ch.Cluster.Router.ForwardToPartitionLeader(topic, partition, cmd)
		if err == nil {
			code, isError := protocol.ErrorCode(resp)
			isLeaderRedirect := isError && (strings.EqualFold(code, "NOT_LEADER") || strings.EqualFold(code, "NOT_PARTITION_LEADER"))
			if !isLeaderRedirect {
				return resp, true, nil
			}
			lastErr = fmt.Errorf("%s", resp)
		} else {
			lastErr = err
		}
		if i < maxRetries-1 {
			if err := waitForContext(ctx, backoffDelay(i, 100*time.Millisecond)); err != nil {
				return "ERROR: request_cancelled", true, err
			}
		}
	}

	return fmt.Sprintf("ERROR: forward_to_partition_leader_failed topic=%s partition=%d reason=%q", topic, partition, lastErr.Error()), true, nil
}

// resolvePartitionLeaderAddr returns the client-facing address of the partition leader.
func (ch *CommandHandler) resolvePartitionLeaderAddr(topicName string, partitionID int) string {
	if !ch.isDistributed() {
		return ch.fallbackClientAddr()
	}

	fsmRef := ch.Cluster.RaftManager.GetFSM()
	if fsmRef == nil {
		return ""
	}

	partitionKey := fmt.Sprintf("%s-%d", topicName, partitionID)
	meta := fsmRef.GetPartitionMetadata(partitionKey)
	if meta == nil {
		return ""
	}

	broker := fsmRef.GetBroker(meta.Leader)
	if broker == nil {
		return ""
	}
	return broker.ClientAddr
}

func (ch *CommandHandler) fallbackClientAddr() string {
	host := ch.Config.AdvertisedClientHost
	if host == "" {
		host = "localhost"
	}
	port := ch.Config.AdvertisedBrokerPort
	if port == 0 {
		port = ch.Config.BrokerPort
	}
	return fmt.Sprintf("%s:%d", host, port)
}

// handleRaftApply processes RAFT_APPLY command (internal, from coordinator to leader).
func (ch *CommandHandler) handleRaftApply(cmd string, clientCtx *ClientContext) string {
	requestCtx := clientCtx.RequestContext()
	rest := cmd[11:] // len("RAFT_APPLY ") = 11

	typeIdx := strings.Index(rest, "type=")
	payloadIdx := strings.Index(rest, "payload=")
	if typeIdx == -1 || payloadIdx == -1 {
		return "ERROR: missing_required_params command=RAFT_APPLY params=type,payload"
	}

	cmdType := strings.TrimSpace(rest[typeIdx+5 : payloadIdx])
	payloadStr := strings.TrimSpace(rest[payloadIdx+8:])

	if cmdType == "" || payloadStr == "" {
		return "ERROR: empty_required_params command=RAFT_APPLY params=type,payload"
	}

	if !ch.isDistributed() {
		return "ERROR: distribution_required command=RAFT_APPLY"
	}

	var payload map[string]interface{}
	if err := json.Unmarshal([]byte(payloadStr), &payload); err != nil {
		return fmt.Sprintf("ERROR: invalid_payload_json reason=%q", err.Error())
	}

	_, outcome, err := ch.applyAndWaitContextWithOutcome(requestCtx, cmdType, payload)
	if err != nil {
		if requestCtx.Err() != nil {
			return requestTimeoutOutcome(requestCtx, outcome.wireValue())
		}
		if errors.Is(err, replicationFSM.ErrPartitionCommitFenced) {
			return "ERROR: PARTITION_LEADER_FENCED outcome=rejected"
		}
		return fmt.Sprintf("%s outcome=%s", formatReplicatedGroupError(err, "raft_apply_failed"), outcome.wireValue())
	}
	return "OK"
}

// applyViaLeader tries local Raft apply first; if not leader, forwards to leader via RAFT_APPLY.
func (ch *CommandHandler) applyViaLeader(cmdType string, payload map[string]interface{}) (interface{}, error) {
	return ch.applyViaLeaderContext(context.Background(), cmdType, payload)
}

func (ch *CommandHandler) applyViaLeaderContext(ctx context.Context, cmdType string, payload map[string]interface{}) (interface{}, error) {
	result, _, err := ch.applyViaLeaderContextWithOutcome(ctx, cmdType, payload)
	return result, err
}

func (ch *CommandHandler) applyViaLeaderWithOutcome(cmdType string, payload map[string]interface{}) (interface{}, raftApplyOutcome, error) {
	return ch.applyViaLeaderContextWithOutcome(context.Background(), cmdType, payload)
}

func (ch *CommandHandler) applyViaLeaderContextWithOutcome(ctx context.Context, cmdType string, payload map[string]interface{}) (interface{}, raftApplyOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	result, localOutcome, err := ch.applyAndWaitContextWithOutcome(ctx, cmdType, payload)
	if err == nil {
		return result, raftApplyApplied, nil
	}

	if !ch.isDistributed() || ch.Cluster.Router == nil {
		return nil, localOutcome, err
	}

	data, jsonErr := json.Marshal(payload)
	if jsonErr != nil {
		return nil, localOutcome, fmt.Errorf("marshal payload: %w", jsonErr)
	}

	forwardCmd := fmt.Sprintf("RAFT_APPLY %stype=%s payload=%s", ch.internalAuthPrefix(), cmdType, string(data))
	select {
	case <-ctx.Done():
		return nil, localOutcome, ctx.Err()
	default:
	}
	resp, fwdErr := ch.Cluster.Router.ForwardToLeader(forwardCmd)
	if fwdErr != nil {
		return nil, raftApplyUnknown, fmt.Errorf("forward raft apply to leader: %w", fwdErr)
	}
	if parsed, isError := protocol.ParseErrorResponse(resp); isError {
		remoteOutcome := raftApplyUnknown
		switch parsed.Fields["outcome"] {
		case "not_accepted":
			remoteOutcome = raftApplyNotAccepted
		case "rejected":
			remoteOutcome = raftApplyRejected
		case "applied":
			remoteOutcome = raftApplyApplied
		}
		if localOutcome == raftApplyUnknown && remoteOutcome != raftApplyApplied {
			remoteOutcome = raftApplyUnknown
		}
		code := parsed.Code
		if strings.EqualFold(code, "PARTITION_LEADER_FENCED") {
			return nil, remoteOutcome, fmt.Errorf("%w: remote partition commit rejected", clusterController.ErrPartitionLeaderFenced)
		}
		return nil, remoteOutcome, fmt.Errorf("leader raft apply: %s", resp)
	}
	return resp, raftApplyApplied, nil
}

func wireErrorCode(response string) string {
	code, ok := protocol.ErrorCode(response)
	if !ok {
		return ""
	}
	return strings.ToUpper(code)
}

func (ch *CommandHandler) applyAndWaitContext(ctx context.Context, cmdType string, payload map[string]interface{}) (interface{}, error) {
	result, _, err := ch.applyAndWaitContextWithOutcome(ctx, cmdType, payload)
	return result, err
}

func (ch *CommandHandler) applyAndWaitContextWithOutcome(ctx context.Context, cmdType string, payload map[string]interface{}) (interface{}, raftApplyOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return nil, raftApplyNotAccepted, ctx.Err()
	default:
	}
	if ch.Cluster == nil {
		return nil, raftApplyNotAccepted, fmt.Errorf("cluster controller is not initialized")
	}
	if ch.Cluster.RaftManager == nil {
		return nil, raftApplyNotAccepted, fmt.Errorf("raft manager not available")
	}
	fsm := ch.Cluster.RaftManager.GetFSM()
	if fsm == nil {
		return nil, raftApplyNotAccepted, fmt.Errorf("fsm not available")
	}

	reqID := uuid.New().String()
	payload["req_id"] = reqID

	data, err := json.Marshal(payload)
	if err != nil {
		return nil, raftApplyNotAccepted, fmt.Errorf("failed to marshal payload: %w", err)
	}

	respChan := fsm.RegisterNotifier(reqID)
	defer fsm.UnregisterNotifier(reqID)

	err = ch.Cluster.RaftManager.ApplyCommand(cmdType, data)
	if err != nil {
		// A synchronous FSM response proves whether the accepted command was
		// applied or rejected. Without one, only ErrNotLeader proves that this
		// manager did not accept the command; every other failure is ambiguous.
		select {
		case res := <-respChan:
			if applyErr, ok := res.(error); ok && applyErr != nil {
				return nil, raftApplyRejected, applyErr
			}
			return res, raftApplyApplied, nil
		default:
		}
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, raftApplyNotAccepted, fmt.Errorf("raft apply failed: %w", err)
		}
		return nil, raftApplyUnknown, fmt.Errorf("raft apply failed: %w", err)
	}

	timer := time.NewTimer(DefaultFSMApplyTimeout)
	defer timer.Stop()

	select {
	case res := <-respChan:
		if err, ok := res.(error); ok && err != nil {
			return nil, raftApplyRejected, err
		}
		return res, raftApplyApplied, nil
	case <-ctx.Done():
		return nil, raftApplyUnknown, ctx.Err()
	case <-timer.C:
		return nil, raftApplyUnknown, fmt.Errorf("timeout waiting for FSM")
	}
}

func (ch *CommandHandler) preparePartitionLeaderSnapshot(topicName string, partitionID int, p *topic.Partition, requiredISR int) (func(), func(), clusterController.PartitionReplicationSnapshot, error) {
	return ch.preparePartitionLeaderSnapshotContext(context.Background(), topicName, partitionID, p, requiredISR)
}

func (ch *CommandHandler) preparePartitionLeaderSnapshotContext(ctx context.Context, topicName string, partitionID int, p *topic.Partition, requiredISR int) (func(), func(), clusterController.PartitionReplicationSnapshot, error) {
	writeLock := ch.partitionWriteLock(topicName, partitionID)
	if err := writeLock.LockContext(ctx); err != nil {
		return nil, nil, clusterController.PartitionReplicationSnapshot{}, err
	}
	release := writeLock.Unlock
	fail := func(err error) (func(), func(), clusterController.PartitionReplicationSnapshot, error) {
		release()
		return nil, nil, clusterController.PartitionReplicationSnapshot{}, err
	}
	if ch.Cluster == nil || ch.Cluster.RaftManager == nil {
		return fail(fmt.Errorf("cluster metadata unavailable"))
	}
	fsmRef := ch.Cluster.RaftManager.GetFSM()
	if fsmRef == nil {
		return fail(fmt.Errorf("cluster metadata unavailable"))
	}
	if err := ch.settlePartitionReadmission(ctx, topicName, partitionID); err != nil {
		return fail(err)
	}
	metadata := fsmRef.GetPartitionMetadata(fmt.Sprintf("%s-%d", topicName, partitionID))
	if metadata == nil {
		return fail(fmt.Errorf("partition metadata not found"))
	}
	if !ch.Cluster.IsAuthorized(topicName, partitionID) {
		return fail(fmt.Errorf("%w: current=%s epoch=%d", clusterController.ErrPartitionLeaderFenced, metadata.Leader, metadata.LeaderEpoch))
	}
	snapshot, err := ch.Cluster.GetPartitionReplicationSnapshot(topicName, partitionID)
	if err != nil {
		return fail(err)
	}
	if currentTopic := ch.TopicManager.GetTopic(topicName); currentTopic == nil {
		return fail(fmt.Errorf("topic lifecycle pending or topic not found"))
	} else if currentTopic.LifecycleEpoch != snapshot.LifecycleEpoch {
		return fail(fmt.Errorf("stale topic lifecycle epoch: current=%d local=%d", snapshot.LifecycleEpoch, currentTopic.LifecycleEpoch))
	}
	if requiredISR > 0 && len(snapshot.ISR) < requiredISR {
		return fail(fmt.Errorf("insufficient_in_sync_replicas current=%d required=%d", len(snapshot.ISR), requiredISR))
	}
	if !metadata.CommittedHWMKnown {
		return fail(fmt.Errorf("partition committed HWM is not initialized; clean bootstrap required"))
	}
	if len(metadata.RecoveryReplicas) > 0 {
		return fail(fmt.Errorf("%w: replica_recovery_pending brokers=%s", errPartitionPreparationPending, strings.Join(metadata.RecoveryReplicas, ",")))
	}
	// Only verified stream append outcomes can be resumed; storage failures
	// and unknown recovery markers still fail the recovery check below.
	if repaired, err := ch.reconcileStreamAppendLocked(ctx, topicName, partitionID, p, snapshot, requiredISR); err != nil {
		return fail(fmt.Errorf("%w: %w", errPartitionPreparationPending, err))
	} else if repaired {
		metadata = fsmRef.GetPartitionMetadata(fmt.Sprintf("%s-%d", topicName, partitionID))
		updated, refreshErr := ch.Cluster.GetPartitionReplicationSnapshot(topicName, partitionID)
		if refreshErr != nil {
			return fail(refreshErr)
		}
		if metadata == nil || !sameReplicationFence(snapshot, updated) || len(updated.RecoveryReplicas) != 0 {
			return fail(fmt.Errorf("stream reconciliation fence changed after commit"))
		}
		snapshot = updated
	}
	if err := ch.verifyPartitionCommitLeadership(ctx, topicName, p); err != nil {
		return fail(fmt.Errorf("verify partition commit evidence for leadership: %w", err))
	}
	if metadata.LocalCommit && p.GetHWM() > metadata.CommittedHWM {
		updated, err := ch.Cluster.GetPartitionReplicationSnapshot(topicName, partitionID)
		if err != nil {
			return fail(err)
		}
		if !sameReplicationFence(snapshot, updated) || !sameReplicationISR(snapshot, updated) {
			return fail(clusterController.ErrPartitionLeaderFenced)
		}
		snapshot = updated
		metadata.CommittedHWM = updated.CommittedHWM
	}
	if recoveryErr := p.RecoveryError(); recoveryErr != nil {
		return fail(fmt.Errorf("%w: %w", errPartitionPreparationPending, recoveryErr))
	}
	if p.NextOffset() < metadata.CommittedHWM || p.GetHWM() > metadata.CommittedHWM {
		return fail(fmt.Errorf("%w: partition is behind authoritative committed HWM: leo=%d hwm=%d committed=%d", errPartitionPreparationPending, p.NextOffset(), p.GetHWM(), metadata.CommittedHWM))
	}
	// This preparation runs for every leader append, not only when leadership
	// changes. A steady partition follows the configured ACK sync policy; any
	// truncation or HWM reconciliation remains an explicit recovery sync point.
	recoveryFlushRequired := p.NextOffset() != metadata.CommittedHWM || p.GetHWM() != metadata.CommittedHWM
	if err := p.ReconcileCommittedHWM(metadata.CommittedHWM); err != nil {
		return fail(fmt.Errorf("%w: partition is not ready for leadership: %w", errPartitionPreparationPending, err))
	}
	if recoveryFlushRequired {
		p.FlushDisk()
	} else {
		p.FlushOnAck()
	}
	releaseMutation := p.BeginReplicationMutation()
	return release, releaseMutation, snapshot, nil
}

func (ch *CommandHandler) partitionPreparationErrorResponse(err error) string {
	if err == nil {
		return ""
	}
	// No append has occurred yet. Report a typed routing/admission rejection
	// and preserve terminal lifecycle or producer fencing in later stages.
	if errors.Is(err, clusterController.ErrPartitionLeaderFenced) {
		return fmt.Sprintf("ERROR: NOT_PARTITION_LEADER outcome=not_accepted reason=%q", err)
	}
	if errors.Is(err, errPartitionPreparationPending) {
		return fmt.Sprintf("ERROR: partition_recovery_pending outcome=not_accepted reason=%q", err)
	}
	if strings.HasPrefix(err.Error(), "insufficient_in_sync_replicas") {
		return "ERROR: " + err.Error()
	}
	return ch.errorResponse(err.Error())
}

// preparePartitionReplica serializes a follower append with local leadership
// changes. The first request for a new leader epoch discards any tail beyond
// the Raft-authoritative committed HWM. A replica below that boundary remains
// fenced to the same leader but is allowed to receive contiguous backfill.
func (ch *CommandHandler) preparePartitionReplica(topicName string, partitionID int, p *topic.Partition, leader string, leaderEpoch int, leaderCommittedHWM *uint64) (func(), error) {
	writeLock := ch.partitionWriteLock(topicName, partitionID)
	writeLock.Lock()
	release := writeLock.Unlock
	fail := func(err error) (func(), error) {
		release()
		return nil, err
	}
	if ch.Cluster == nil || ch.Cluster.RaftManager == nil {
		return fail(fmt.Errorf("cluster metadata unavailable"))
	}
	fsmRef := ch.Cluster.RaftManager.GetFSM()
	if fsmRef == nil {
		return fail(fmt.Errorf("cluster metadata unavailable"))
	}
	metadata := fsmRef.GetPartitionMetadata(fmt.Sprintf("%s-%d", topicName, partitionID))
	if metadata == nil {
		return fail(fmt.Errorf("partition metadata not found"))
	}
	if metadata.Leader != leader || metadata.LeaderEpoch != leaderEpoch {
		return fail(fmt.Errorf(
			"%w: current=%s/%d requested=%s/%d",
			clusterController.ErrPartitionLeaderFenced,
			metadata.Leader,
			metadata.LeaderEpoch,
			leader,
			leaderEpoch,
		))
	}
	metadataLifecycleEpoch := metadata.LifecycleEpoch
	if metadataLifecycleEpoch == 0 {
		return fail(fmt.Errorf("partition lifecycle epoch is not initialized; clean bootstrap required"))
	}
	if pTopic := ch.TopicManager.GetTopic(topicName); pTopic == nil {
		return fail(fmt.Errorf("topic lifecycle pending or topic not found"))
	} else if pTopic.LifecycleEpoch != metadataLifecycleEpoch {
		return fail(fmt.Errorf("stale topic lifecycle epoch: current=%d local=%d", metadataLifecycleEpoch, pTopic.LifecycleEpoch))
	}
	if !metadata.CommittedHWMKnown {
		return fail(fmt.Errorf("partition committed HWM is not initialized; clean bootstrap required"))
	}
	key := fmt.Sprintf("%s-%d", topicName, partitionID)
	wantedFence := partitionLeadershipFence{leader: leader, epoch: leaderEpoch}
	preparedFence, prepared := ch.partitionPreparedEpochs.Load(key)
	if !prepared || preparedFence.(partitionLeadershipFence) != wantedFence {
		committedHWM := metadata.CommittedHWM
		if leaderCommittedHWM != nil && *leaderCommittedHWM > committedHWM {
			committedHWM = *leaderCommittedHWM
		}
		if p.NextOffset() >= committedHWM {
			if err := p.ReconcileCommittedHWM(committedHWM); err != nil {
				return fail(fmt.Errorf("partition is not ready for replica append: %w", err))
			}
			p.FlushDisk()
		}
		ch.partitionPreparedEpochs.Store(key, wantedFence)
	}
	releaseMutation := p.BeginReplicationMutation()
	return func() {
		releaseMutation()
		release()
	}, nil
}

func (ch *CommandHandler) commitPartitionHWMAtEpoch(topicName string, partitionID int, hwm uint64, leader string, leaderEpoch int, lifecycleEpoch uint64, routes ...*types.ConsumerMetadataRoute) error {
	var route *types.ConsumerMetadataRoute
	if len(routes) > 0 {
		route = routes[0]
	}
	_, err := ch.applyViaLeader("PARTITION_COMMIT", map[string]interface{}{
		"topic":           topicName,
		"partition":       partitionID,
		"leader":          leader,
		"leader_epoch":    leaderEpoch,
		"hwm":             hwm,
		"lifecycle_epoch": lifecycleEpoch,
		"consumer_route":  route,
	})
	if errors.Is(err, replicationFSM.ErrPartitionCommitFenced) {
		return fmt.Errorf("%w: %v", clusterController.ErrPartitionLeaderFenced, err)
	}
	return err
}

func (ch *CommandHandler) validateReplicaLeader(cmd types.MessageCommand) string {
	if !ch.isDistributed() {
		return ""
	}
	if ch.Cluster == nil || ch.Cluster.RaftManager == nil || ch.Cluster.RaftManager.GetFSM() == nil {
		return "ERROR: cluster_metadata_unavailable command=REPLICATE_MESSAGE"
	}
	if err := ch.Cluster.RaftManager.GetFSM().ValidateConsumerMetadataMessages(cmd); err != nil {
		return fmt.Sprintf("ERROR: consumer_route_fenced reason=%q", err)
	}
	metadata := ch.Cluster.RaftManager.GetFSM().GetPartitionMetadata(fmt.Sprintf("%s-%d", cmd.Topic, cmd.Partition))
	if metadata == nil {
		return fmt.Sprintf("ERROR: partition_metadata_not_found topic=%s partition=%d", cmd.Topic, cmd.Partition)
	}
	if cmd.LeaderID == "" || cmd.LeaderEpoch == 0 {
		return "ERROR: missing_leader_fence command=REPLICATE_MESSAGE"
	}
	if cmd.LeaderID != metadata.Leader {
		return fmt.Sprintf("ERROR: NOT_PARTITION_LEADER leader=%s requested_leader=%s", metadata.Leader, cmd.LeaderID)
	}
	if cmd.LeaderEpoch != metadata.LeaderEpoch {
		return fmt.Sprintf("ERROR: STALE_LEADER_EPOCH current=%d requested=%d", metadata.LeaderEpoch, cmd.LeaderEpoch)
	}
	metadataLifecycleEpoch := metadata.LifecycleEpoch
	if metadataLifecycleEpoch == 0 {
		metadataLifecycleEpoch = topic.InitialLifecycleEpoch
	}
	if cmd.LifecycleEpoch == 0 {
		if metadataLifecycleEpoch > topic.InitialLifecycleEpoch {
			return "ERROR: missing_topic_lifecycle_epoch command=REPLICATE_MESSAGE"
		}
	} else if cmd.LifecycleEpoch != metadataLifecycleEpoch {
		return fmt.Sprintf("ERROR: STALE_TOPIC_LIFECYCLE_EPOCH current=%d requested=%d", metadataLifecycleEpoch, cmd.LifecycleEpoch)
	}
	return ""
}
