package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/client"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

type RaftInterface interface {
	Apply([]byte, time.Duration) raft.ApplyFuture
	AddVoter(raft.ServerID, raft.ServerAddress, uint64, time.Duration) raft.IndexFuture
	RemoveServer(raft.ServerID, uint64, time.Duration) raft.IndexFuture
	Leader() raft.ServerAddress
	State() raft.RaftState
	CurrentTerm() uint64
	GetConfiguration() raft.ConfigurationFuture
	BootstrapCluster(raft.Configuration) raft.Future
	LeadershipTransfer() raft.Future
	Shutdown() raft.Future
	Stats() map[string]string
}

type RaftStatus struct {
	State             string
	AppliedIndex      uint64
	CommitIndex       uint64
	LastLogIndex      uint64
	LastSnapshotIndex uint64
	LastSnapshotTerm  uint64
}

const (
	recoveredPartitionReplayNoProgressTimeout = 2 * time.Minute
	recoveredPartitionReplayPollInterval      = 500 * time.Millisecond
	defaultRaftApplyTimeout                   = 5 * time.Second
	// Topic deletion and truncation synchronously close derived state and
	// materialize storage in the FSM. Keep their admission bounded, but do not
	// force that filesystem work through the latency budget for ordinary data
	// and consumer commands.
	topicLifecycleRaftApplyTimeout = 60 * time.Second
)

type raftStatsReader interface {
	Stats() map[string]string
}

type recoveredPartitionState interface {
	AppliedIndex() uint64
	HasPendingPartitionRecovery() bool
	FinalizeRecoveredPartitions() error
	ValidateLocalLeaderLogs(string) error
}

type recoveredPartitionReplayProgress struct {
	snapshotIndex uint64
	commitIndex   uint64
	lastLogIndex  uint64
	appliedIndex  uint64
	targetIndex   uint64
}

func (p recoveredPartitionReplayProgress) advancedSince(previous recoveredPartitionReplayProgress) bool {
	return p.snapshotIndex > previous.snapshotIndex ||
		p.commitIndex > previous.commitIndex ||
		p.lastLogIndex > previous.lastLogIndex ||
		p.appliedIndex > previous.appliedIndex ||
		p.targetIndex > previous.targetIndex
}

func (p recoveredPartitionReplayProgress) mergeMax(other recoveredPartitionReplayProgress) recoveredPartitionReplayProgress {
	if other.snapshotIndex > p.snapshotIndex {
		p.snapshotIndex = other.snapshotIndex
	}
	if other.commitIndex > p.commitIndex {
		p.commitIndex = other.commitIndex
	}
	if other.lastLogIndex > p.lastLogIndex {
		p.lastLogIndex = other.lastLogIndex
	}
	if other.appliedIndex > p.appliedIndex {
		p.appliedIndex = other.appliedIndex
	}
	if other.targetIndex > p.targetIndex {
		p.targetIndex = other.targetIndex
	}
	return p
}

type ISRManagerInterface interface {
	HasQuorum(topic string, partition int, minISR int) bool
	UpdateHeartbeat(brokerID string)
	BuildCatchupProofs() []fsm.ISRCatchupProof
	SubmitCatchupProofs(nodeID string, proofs []fsm.ISRCatchupProof) error
	GetISR(topic string, partition int) []string
	ComputeISR(topic string, partition int) []string
	SetLeader(isLeader bool)
	Start()
}

type RaftReplicationManager struct {
	raft       RaftInterface
	fsm        *fsm.BrokerFSM
	isrManager ISRManagerInterface

	brokerID    string
	localAddr   string
	peers       map[string]string // brokerID -> addr
	mu          sync.RWMutex
	membership  sync.Mutex
	raftStore   *raftboltdb.BoltStore
	commitStore *partitioncommit.Store
	snapshots   raft.SnapshotStore

	isLeader          atomic.Bool
	leaderCh          chan bool
	backgroundCancel  context.CancelFunc
	backgroundWorkers sync.WaitGroup
}

func NewRaftReplicationManager(ctx context.Context, cfg *config.Config, brokerID string, topicManager *topic.TopicManager, coordinator *coordinator.Coordinator, client client.TCPClusterClient) (*RaftReplicationManager, error) {
	brokerFSM := fsm.NewBrokerFSMWithTransactionCoordinatorShards(topicManager, coordinator, cfg.TransactionCoordinatorShards)
	brokerFSM.SetConsumerEmptyISRProofEnabled(cfg.ConsumerEmptyISRRecoveryEnabled)
	// Raft may restore snapshots and replay empty-ISR recovery entries during
	// NewRaft, so Apply must see the configured cluster default immediately.
	brokerFSM.SetDefaultMinISR(cfg.MinInSyncReplicas)
	// NewRaft can restore and replay committed TXN_SYNC entries before the
	// command handler exists. The manager must already be attached, and the
	// handler must later reuse it rather than replacing the recovered state.
	brokerFSM.SetTransactionManager(transaction.NewManagerWithLimits(
		time.Duration(cfg.TransactionalIDExpirationMS)*time.Millisecond,
		cfg.TransactionCoordinatorShards,
		transaction.Limits{
			MaxTransactions: cfg.MaxTransactions,
			MaxRecords:      cfg.MaxTransactionRecords,
			MaxBytes:        cfg.MaxTransactionBytes,
			MaxOffsets:      cfg.MaxTransactionOffsets,
		},
	))

	localAddr := fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.RaftPort)
	raftCfg, err := buildRaftConfig(cfg, brokerID)
	if err != nil {
		return nil, err
	}

	notifyCh := make(chan bool, 10)
	raftCfg.NotifyCh = notifyCh

	if len(cfg.StaticClusterMembers) >= 3 {
		raftCfg.PreVoteDisabled = true
	}

	dataDir := filepath.Join(cfg.LogDir, "raft")
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		util.Error("Failed to create raft data directory %s: %v", dataDir, err)
		return nil, fmt.Errorf("failed to create raft data directory: %w", err)
	}
	if err := ensureRaftRecoveryFormat(dataDir); err != nil {
		return nil, err
	}
	existingFormat, err := readRaftFormatMarker(dataDir)
	if err != nil {
		return nil, err
	}
	localCommitConfigured := cfg.PartitionLocalCommits || existingFormat >= raftFormatVersionPartitionLocalCommit

	raftStore, err := newDurableRaftStore(dataDir)
	if err != nil {
		return nil, fmt.Errorf("failed to open durable raft store: %w", err)
	}
	lastLogIndex, err := raftStore.LastIndex()
	if err != nil {
		_ = raftStore.Close()
		return nil, fmt.Errorf("inspect durable raft log: %w", err)
	}
	hasLocalPartitionState := localPartitionsNeedRecoveryFence(topicManager)
	if lastLogIndex > 0 || hasLocalPartitionState {
		// A restart can recover by receiving committed logs from its peers without
		// first invoking Restore or retaining a local log entry. A non-empty local
		// partition therefore also proves that an HWM checkpoint or uncommitted tail
		// needs staging. Topic definitions alone are not enough: clean bootstrap
		// creates the empty internal topic before Raft starts, and fencing that state
		// would prevent fresh followers from joining the cluster.
		// Do this before NewRaft starts applying commands so an early topic command
		// cannot treat a later committed local boundary as a regression.
		brokerFSM.BeginRecoveredPartitionReplay()
	}

	snapshots, err := raft.NewFileSnapshotStore(dataDir, 3, os.Stderr)
	if err != nil {
		_ = raftStore.Close()
		util.Error("Failed to create snapshot store: %v", err)
		return nil, fmt.Errorf("failed to create snapshot store: %w", err)
	}

	bindAddr := fmt.Sprintf("0.0.0.0:%d", cfg.RaftPort)
	transport, err := newRaftNetworkTransport(cfg, bindAddr, localAddr)
	if err != nil {
		_ = raftStore.Close()
		util.Error("Failed to create raft transport: %v", err)
		return nil, fmt.Errorf("failed to create transport: %w", err)
	}

	var commitStore *partitioncommit.Store
	if localCommitConfigured {
		commitStore, err = partitioncommit.Open(filepath.Join(dataDir, "partition-commits.db"))
		if err != nil {
			_ = raftStore.Close()
			_ = transport.Close()
			return nil, err
		}
	}
	keepCommitStore := false
	defer func() {
		if commitStore != nil && !keepCommitStore {
			_ = commitStore.Close()
		}
	}()
	brokerFSM.SetPartitionCommitStore(brokerID, commitStore)
	r, err := raft.NewRaft(raftCfg, brokerFSM, raftStore, raftStore, snapshots, transport)
	if err != nil {
		_ = raftStore.Close()
		_ = transport.Close()
		util.Error("Failed to create raft instance: %v", err)
		return nil, fmt.Errorf("failed to create raft: %w", err)
	}

	if cfg.BootstrapCluster {
		util.Info("🚀 Raft node %s checking if bootstrap is needed", brokerID)
		if confFuture := r.GetConfiguration(); confFuture.Error() == nil {
			conf := confFuture.Configuration()
			if len(conf.Servers) == 0 {
				var bootstrapConfig raft.Configuration
				shouldBootstrap := true
				if cfg.BootstrapSoleVoter {
					util.Info("🚀 No Raft servers found, bootstrapping sole voter %s", brokerID)
					bootstrapConfig = raft.Configuration{Servers: []raft.Server{{
						ID: raft.ServerID(brokerID), Address: raft.ServerAddress(localAddr), Suffrage: raft.Voter,
					}}}
				} else if len(cfg.StaticClusterMembers) == 0 {
					shouldBootstrap = false
					util.Info("ℹ️ No Raft servers or static cluster members found for node %s, skipping bootstrap", brokerID)
				} else {
					util.Info("🚀 No Raft servers found, starting static cluster bootstrap (members=%v)", cfg.StaticClusterMembers)
					var err error
					bootstrapConfig, err = bootstrapConfiguration(brokerID, localAddr, cfg.StaticClusterMembers)
					if err != nil {
						return nil, fmt.Errorf("build bootstrap configuration: %w", err)
					}
				}
				if shouldBootstrap {
					if err := r.BootstrapCluster(bootstrapConfig).Error(); err != nil {
						util.Error("❌ Raft bootstrap failed for node %s: %v", brokerID, err)
						return nil, fmt.Errorf("bootstrap failed: %w", err)
					}
					util.Info("✅ Raft cluster bootstrap initiated with %d servers on node %s", len(bootstrapConfig.Servers), brokerID)
				}
			} else {
				util.Info("ℹ️ Raft node %s already has %d servers in configuration, skipping bootstrap", brokerID, len(conf.Servers))
			}
		} else {
			util.Error("❌ Failed to get Raft configuration for node %s: %v", brokerID, confFuture.Error())
		}
	}
	if err := awaitRecoveredPartitionReplay(ctx, r, raftStore, brokerFSM, brokerID, recoveredPartitionReplayNoProgressTimeout); err != nil {
		_ = r.Shutdown().Error()
		_ = raftStore.Close()
		_ = transport.Close()
		return nil, err
	}
	format := raftFormatVersionCurrent
	if localCommitConfigured {
		format = raftFormatVersionPartitionLocalReadmission
	}
	if err := upgradeRaftRecoveryFormatTo(dataDir, format); err != nil {
		_ = r.Shutdown().Error()
		_ = raftStore.Close()
		_ = transport.Close()
		return nil, err
	}

	brokerFSM.SetPartitionLocalCommitReady(format >= raftFormatVersionPartitionLocalReadmission)

	rm := &RaftReplicationManager{
		raft:        r,
		fsm:         brokerFSM,
		brokerID:    brokerID,
		localAddr:   localAddr,
		peers:       make(map[string]string),
		leaderCh:    make(chan bool, 10),
		raftStore:   raftStore,
		commitStore: commitStore,
		snapshots:   snapshots,
	}

	ctx, rm.backgroundCancel = context.WithCancel(ctx)
	rm.isrManager = NewISRManager(ctx, brokerFSM, brokerID, 5*time.Second, rm, cfg.MinInSyncReplicas)
	rm.isrManager.Start()
	rm.backgroundWorkers.Add(3)
	go func() {
		defer rm.backgroundWorkers.Done()
		rm.observeLeadershipContext(ctx, notifyCh)
	}()
	go func() {
		defer rm.backgroundWorkers.Done()
		watchRecoveredPartitionReplay(ctx, rm.raft, rm.raftStore, rm.fsm, rm.brokerID, recoveredPartitionReplayPollInterval, recoveredPartitionReplayNoProgressTimeout)
	}()
	go func() {
		defer rm.backgroundWorkers.Done()
		rm.reconcileTopicMaterializations(ctx, 5*time.Second)
	}()

	keepCommitStore = true
	return rm, nil
}

// watchRecoveredPartitionReplay closes recovery fences raised by snapshots
// installed after startup. NewRaft can return after replaying local state and
// receive a newer leader snapshot later, so the one startup wait above is not
// sufficient for the lifetime of a follower.
func watchRecoveredPartitionReplay(
	ctx context.Context,
	r raftStatsReader,
	logStore raft.LogStore,
	brokerFSM recoveredPartitionState,
	brokerID string,
	pollInterval time.Duration,
	noProgressTimeout time.Duration,
) {
	if pollInterval <= 0 {
		pollInterval = recoveredPartitionReplayPollInterval
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !brokerFSM.HasPendingPartitionRecovery() {
			continue
		}
		if err := awaitRecoveredPartitionReplay(ctx, r, logStore, brokerFSM, brokerID, noProgressTimeout); err != nil {
			if ctx.Err() != nil {
				return
			}
			util.Warn("Recovered partition replay remains pending on broker %s: %v", brokerID, err)
		}
	}
}

func localPartitionsNeedRecoveryFence(topicManager *topic.TopicManager) bool {
	if topicManager == nil {
		return false
	}
	for _, definition := range topicManager.ExportDefinitions() {
		localTopic := topicManager.GetTopic(definition.Name)
		if localTopic == nil {
			continue
		}
		for _, partition := range localTopic.Partitions {
			if partition != nil && (partition.NextOffset() > 0 || partition.GetHWM() > 0 || partition.SnapshotRecoveryPending()) {
				return true
			}
		}
	}
	return false
}

func awaitRecoveredPartitionReplay(ctx context.Context, r raftStatsReader, logStore raft.LogStore, brokerFSM recoveredPartitionState, brokerID string, noProgressTimeout time.Duration) error {
	if brokerFSM == nil || !brokerFSM.HasPendingPartitionRecovery() {
		return nil
	}
	if noProgressTimeout <= 0 {
		noProgressTimeout = recoveredPartitionReplayNoProgressTimeout
	}
	deadline := time.NewTimer(noProgressTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	progressLog := time.NewTicker(10 * time.Second)
	defer progressLog.Stop()

	var furthestProgress recoveredPartitionReplayProgress
	var latestProgress recoveredPartitionReplayProgress
	var scannedSnapshotIndex uint64
	var scannedCommitIndex uint64
	var targetIndex uint64
	targetKnown := false
	initialized := false
	for {
		stats := r.Stats()
		snapshotIndex, snapshotErr := strconv.ParseUint(stats["last_snapshot_index"], 10, 64)
		commitIndex, commitErr := strconv.ParseUint(stats["commit_index"], 10, 64)
		lastLogIndex, lastLogErr := strconv.ParseUint(stats["last_log_index"], 10, 64)
		latestProgress = recoveredPartitionReplayProgress{
			snapshotIndex: snapshotIndex,
			commitIndex:   commitIndex,
			lastLogIndex:  lastLogIndex,
			appliedIndex:  brokerFSM.AppliedIndex(),
		}
		// An installed snapshot covers its committed prefix even when Raft's
		// physical log store still ends before that snapshot. Require actual log
		// coverage only for a committed tail beyond the snapshot boundary.
		if snapshotErr == nil && commitErr == nil && lastLogErr == nil && commitIndex >= snapshotIndex && max(lastLogIndex, snapshotIndex) >= commitIndex {
			scanStart := snapshotIndex
			if targetKnown && snapshotIndex == scannedSnapshotIndex && commitIndex >= scannedCommitIndex {
				scanStart = scannedCommitIndex
			} else {
				targetIndex = 0
				targetKnown = false
			}
			if !targetKnown || commitIndex > scannedCommitIndex {
				candidate, err := highestFSMCommandIndex(logStore, scanStart, commitIndex)
				if err == nil {
					if candidate > targetIndex {
						targetIndex = candidate
					}
					scannedSnapshotIndex = snapshotIndex
					scannedCommitIndex = commitIndex
					targetKnown = true
				} else if !errors.Is(err, raft.ErrLogNotFound) {
					return fmt.Errorf("inspect committed Raft replay range: %w", err)
				}
			}
			latestProgress.targetIndex = targetIndex
			if targetKnown && latestProgress.appliedIndex >= targetIndex && recoveredRaftAuthorityKnown(stats) {
				latestCommit, parseErr := strconv.ParseUint(r.Stats()["commit_index"], 10, 64)
				if parseErr == nil && latestCommit == commitIndex {
					// Validate before finalization because finalization clears the
					// recovery fence. A missing committed leader range must keep the
					// broker fenced so readiness remains failed and a later retry can
					// recover after leadership or local data changes.
					if err := brokerFSM.ValidateLocalLeaderLogs(brokerID); err != nil {
						return err
					}
					if err := brokerFSM.FinalizeRecoveredPartitions(); err != nil {
						if !errors.Is(err, fsm.ErrRecoveredPartitionAuthorityPending) {
							return fmt.Errorf("finalize recovered partitions after Raft replay: %w", err)
						}
					} else {
						return nil
					}
				}
			}
		}
		if !initialized {
			furthestProgress = latestProgress
			initialized = true
		} else if latestProgress.advancedSince(furthestProgress) {
			furthestProgress = furthestProgress.mergeMax(latestProgress)
			if !deadline.Stop() {
				select {
				case <-deadline.C:
				default:
				}
			}
			deadline.Reset(noProgressTimeout)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for recovered partition Raft replay: %w", ctx.Err())
		case <-deadline.C:
			return fmt.Errorf(
				"timed out waiting for recovered partition Raft replay after %s without progress (snapshot_index=%d commit_index=%d last_log_index=%d applied_index=%d target_index=%d)",
				noProgressTimeout,
				latestProgress.snapshotIndex,
				latestProgress.commitIndex,
				latestProgress.lastLogIndex,
				latestProgress.appliedIndex,
				latestProgress.targetIndex,
			)
		case <-progressLog.C:
			util.Info(
				"Waiting for recovered partition Raft replay on broker %s: snapshot_index=%d commit_index=%d last_log_index=%d applied_index=%d target_index=%d",
				brokerID,
				latestProgress.snapshotIndex,
				latestProgress.commitIndex,
				latestProgress.lastLogIndex,
				latestProgress.appliedIndex,
				latestProgress.targetIndex,
			)
		case <-ticker.C:
		}
	}
}

func recoveredRaftAuthorityKnown(stats map[string]string) bool {
	state := strings.TrimSpace(stats["state"])
	if state == "" {
		// Keep compatibility with narrow test/status implementations. Hashicorp
		// Raft always publishes state in production.
		return true
	}
	if state == raft.Leader.String() {
		return true
	}
	if state != raft.Follower.String() {
		return false
	}
	lastContact := strings.TrimSpace(stats["last_contact"])
	return lastContact != "" && !strings.EqualFold(lastContact, "never")
}

func highestFSMCommandIndex(logStore raft.LogStore, snapshotIndex, commitIndex uint64) (uint64, error) {
	var target uint64
	for index := snapshotIndex + 1; index <= commitIndex; index++ {
		var entry raft.Log
		if err := logStore.GetLog(index, &entry); err != nil {
			return 0, err
		}
		if entry.Type == raft.LogCommand {
			target = index
		}
	}
	return target, nil
}

func buildRaftConfig(cfg *config.Config, brokerID string) (*raft.Config, error) {
	if cfg == nil {
		return nil, fmt.Errorf("raft config is required")
	}
	if cfg.RaftSnapshotIntervalMS < 5 {
		return nil, fmt.Errorf("raft_snapshot_interval_ms must be at least 5")
	}
	if cfg.RaftSnapshotThreshold == 0 {
		return nil, fmt.Errorf("raft_snapshot_threshold must be greater than zero")
	}

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(brokerID)
	raftCfg.SnapshotInterval = time.Duration(cfg.RaftSnapshotIntervalMS) * time.Millisecond
	raftCfg.SnapshotThreshold = cfg.RaftSnapshotThreshold
	raftCfg.TrailingLogs = cfg.RaftTrailingLogs

	// Raft Security Rule: HeartbeatTimeout must be larger than LeaderLeaseTimeout.
	raftCfg.HeartbeatTimeout = 1000 * time.Millisecond
	raftCfg.ElectionTimeout = 2000 * time.Millisecond
	raftCfg.LeaderLeaseTimeout = 800 * time.Millisecond
	raftCfg.CommitTimeout = 50 * time.Millisecond
	raftCfg.LogLevel = "Info"

	if err := raft.ValidateConfig(raftCfg); err != nil {
		return nil, fmt.Errorf("invalid raft config: %w", err)
	}
	return raftCfg, nil
}

func (rm *RaftReplicationManager) reconcileTopicMaterializations(ctx context.Context, interval time.Duration) {
	runMaterializations(ctx, rm.fsm, rm.brokerID, interval, materializationClock{time.Now, waitMaterialization})
}
func (rm *RaftReplicationManager) observeLeadershipContext(ctx context.Context, notifyCh <-chan bool) {
	for {
		var isLeader bool
		select {
		case <-ctx.Done():
			return
		case value, ok := <-notifyCh:
			if !ok {
				return
			}
			isLeader = value
		}
		rm.isLeader.Store(isLeader)

		if rm.isrManager != nil {
			rm.isrManager.SetLeader(isLeader)
		}

		select {
		case rm.leaderCh <- isLeader:
		default:
		}
	}
}

func (rm *RaftReplicationManager) GetISRManager() ISRManagerInterface {
	return rm.isrManager
}

func (rm *RaftReplicationManager) IsLeader() bool {
	return rm.isLeader.Load()
}

// LeaderTerm rejects stale leadership notifications and elections that overlap
// the state read. A broker can regain leadership between two discovery ticks.
func (rm *RaftReplicationManager) LeaderTerm() (uint64, bool) {
	if !rm.IsLeader() {
		return 0, false
	}
	term := rm.raft.CurrentTerm()
	return term, rm.raft.State() == raft.Leader && rm.raft.CurrentTerm() == term
}

func (rm *RaftReplicationManager) LeaderCh() <-chan bool {
	return rm.leaderCh
}

func (rm *RaftReplicationManager) GetLeaderAddress() string {
	return string(rm.raft.Leader())
}

func (rm *RaftReplicationManager) GetRaftStatus() (RaftStatus, error) {
	if rm == nil || rm.raft == nil {
		return RaftStatus{}, fmt.Errorf("raft is not available")
	}
	stats := rm.raft.Stats()
	state := strings.TrimSpace(stats["state"])
	if state == "" {
		return RaftStatus{}, fmt.Errorf("raft stat %q is missing or blank", "state")
	}
	status := RaftStatus{State: state}
	fields := []struct {
		key    string
		target *uint64
	}{
		{key: "applied_index", target: &status.AppliedIndex},
		{key: "commit_index", target: &status.CommitIndex},
		{key: "last_log_index", target: &status.LastLogIndex},
		{key: "last_snapshot_index", target: &status.LastSnapshotIndex},
		{key: "last_snapshot_term", target: &status.LastSnapshotTerm},
	}
	for _, field := range fields {
		value, ok := stats[field.key]
		if !ok {
			return RaftStatus{}, fmt.Errorf("raft stat %q is missing", field.key)
		}
		parsed, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return RaftStatus{}, fmt.Errorf("parse raft stat %q: %w", field.key, err)
		}
		*field.target = parsed
	}
	return status, nil
}

func (rm *RaftReplicationManager) GetFSM() *fsm.BrokerFSM {
	return rm.fsm
}

func (rm *RaftReplicationManager) GetConfiguration() raft.ConfigurationFuture {
	return rm.raft.GetConfiguration()
}

func (rm *RaftReplicationManager) ApplyCommand(prefix string, data []byte) error {
	if prefix == "PARTITION_LOCAL_COMMIT_ACTIVATE" {
		return rm.applyPartitionCommitActivation(context.Background(), data)
	}
	if prefix == "CONSUMER_EMPTY_ISR_ACTIVATE" {
		return rm.applyConsumerEmptyISRActivation(context.Background())
	}
	fullCmd := []byte(fmt.Sprintf("%s:%s", prefix, string(data)))
	timeout := raftApplyTimeoutForCommand(prefix)
	future := rm.raft.Apply(fullCmd, timeout)
	var err error
	if isTopicLifecycleCommand(prefix) {
		err = waitForApplyFuture(future, timeout)
		if errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("raft apply outcome unknown after %s: %w", timeout, err)
		}
	} else {
		err = future.Error()
	}
	return applyCommandResult(future, err)
}

// ApplyCommandContext waits for an FSM decision on a raw command without
// changing its payload. Canceling the wait does not revoke an admitted entry.
func (rm *RaftReplicationManager) ApplyCommandContext(ctx context.Context, prefix string, data []byte) error {
	if prefix == "PARTITION_LOCAL_COMMIT_ACTIVATE" {
		return rm.applyPartitionCommitActivation(ctx, data)
	}
	if prefix == "CONSUMER_EMPTY_ISR_ACTIVATE" {
		return rm.applyConsumerEmptyISRActivation(ctx)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	timeout := raftApplyTimeoutForCommand(prefix)
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline))
		if timeout <= 0 {
			return context.DeadlineExceeded
		}
	}
	future := rm.raft.Apply([]byte(prefix+":"+string(data)), timeout)
	return applyCommandResult(future, waitForApplyFutureContext(ctx, future))
}

// Re-read Raft membership under the same lock used for voter admission. The
// controller's capability check is only an optimization; an admitted member
// must not race an irreversible protocol activation.
func (rm *RaftReplicationManager) applyConsumerEmptyISRActivation(ctx context.Context) error {
	rm.membership.Lock()
	defer rm.membership.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !rm.IsLeader() {
		return raft.ErrNotLeader
	}
	barrier, ok := rm.raft.(interface {
		Barrier(time.Duration) raft.Future
	})
	if !ok {
		return errors.New("consumer empty ISR activation barrier unavailable")
	}
	if err := barrier.Barrier(defaultRaftApplyTimeout).Error(); err != nil {
		return err
	}
	configuration := rm.raft.GetConfiguration()
	if err := configuration.Error(); err != nil {
		return err
	}
	var voters []string
	for _, server := range configuration.Configuration().Servers {
		broker := rm.fsm.GetBroker(string(server.ID))
		if broker == nil || broker.RecoveryProtocol < fsm.ConsumerEmptyISRRecoveryProtocolVersion || broker.IncarnationID == "" || broker.IncarnationEpoch == 0 {
			return fmt.Errorf("consumer empty ISR activation requires current capability for Raft member %s", server.ID)
		}
		voters = append(voters, string(server.ID))
	}
	sort.Strings(voters)
	command, err := rm.fsm.BuildConsumerEmptyISRActivation(voters)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(command)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	future := rm.raft.Apply(append([]byte("CONSUMER_EMPTY_ISR_ACTIVATE:"), payload...), defaultRaftApplyTimeout)
	return applyCommandResult(future, future.Error())
}

func (rm *RaftReplicationManager) applyPartitionCommitActivation(ctx context.Context, data []byte) error {
	rm.membership.Lock()
	defer rm.membership.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !rm.IsLeader() {
		return raft.ErrNotLeader
	}
	barrier, ok := rm.raft.(interface {
		Barrier(time.Duration) raft.Future
	})
	if !ok {
		return errors.New("partition commit activation barrier is unavailable")
	}
	if err := barrier.Barrier(defaultRaftApplyTimeout).Error(); err != nil {
		return err
	}
	configuration := rm.raft.GetConfiguration()
	if err := configuration.Error(); err != nil {
		return err
	}
	var cmd fsm.PartitionLocalCommitActivation
	if err := json.Unmarshal(data, &cmd); err != nil {
		return err
	}
	servers := configuration.Configuration().Servers
	ids := make([]string, 0, len(servers))
	for _, server := range servers {
		ids = append(ids, string(server.ID))
	}
	members, err := rm.fsm.PartitionCommitActivationMembers(ids)
	if err != nil {
		return err
	}
	cmd.Members = members
	payload, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep membership ordered until the admitted activation has an outcome.
	future := rm.raft.Apply(append([]byte("PARTITION_LOCAL_COMMIT_ACTIVATE:"), payload...), defaultRaftApplyTimeout)
	return applyCommandResult(future, future.Error())
}

func applyCommandResult(future raft.ApplyFuture, err error) error {
	if err != nil {
		return err
	}
	if err, ok := future.Response().(error); ok {
		return err
	}
	return nil
}

func raftApplyTimeoutForCommand(prefix string) time.Duration {
	if isTopicLifecycleCommand(prefix) {
		return topicLifecycleRaftApplyTimeout
	}
	return defaultRaftApplyTimeout
}

func isTopicLifecycleCommand(prefix string) bool {
	return prefix == "TOPIC_DELETE" || prefix == "TOPIC_TRUNCATE"
}

func waitForApplyFuture(future raft.ApplyFuture, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return waitForApplyFutureContext(ctx, future)
}

func waitForApplyFutureContext(ctx context.Context, future raft.ApplyFuture) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	result := make(chan error, 1)
	go func() {
		result <- future.Error()
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (rm *RaftReplicationManager) AddVoter(id string, addr string) error {
	return rm.AddVoterAtIndex(id, addr, 0)
}

func (rm *RaftReplicationManager) AddVoterAtIndex(id string, addr string, configurationIndex uint64) error {
	rm.membership.Lock()
	defer rm.membership.Unlock()
	if rm.fsm != nil && rm.fsm.ConsumerEmptyISREnabled() {
		broker := rm.fsm.GetBroker(id)
		if broker == nil || broker.Addr != addr || broker.Status != "active" || broker.RecoveryProtocol < fsm.ConsumerEmptyISRRecoveryProtocolVersion || broker.IncarnationID == "" || broker.IncarnationEpoch == 0 {
			return fmt.Errorf("voter %s requires current consumer empty ISR recovery capability", id)
		}
	}
	if rm.fsm != nil && rm.fsm.HasPartitionLocalCommitAuthority() {
		broker := rm.fsm.GetBroker(id)
		if broker == nil || broker.Addr != addr || broker.Status != "active" ||
			!broker.PartitionCommitEvidence || !broker.PartitionLocalCommit || !broker.PartitionLocalReadmission {
			return fmt.Errorf("voter %s requires a current partition-local commit registration", id)
		}
	}
	future := rm.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), configurationIndex, 10*time.Second)
	if err := future.Error(); err != nil {
		return err
	}

	rm.mu.Lock()
	rm.peers[id] = addr
	rm.mu.Unlock()
	return nil
}

func (rm *RaftReplicationManager) RemoveServer(id string) error {
	rm.membership.Lock()
	defer rm.membership.Unlock()
	future := rm.raft.RemoveServer(raft.ServerID(id), 0, 10*time.Second)
	if err := future.Error(); err == nil {
		rm.mu.Lock()
		delete(rm.peers, id)
		rm.mu.Unlock()
	}
	return future.Error()
}

func (rm *RaftReplicationManager) ReplicateWithQuorum(topic string, partition int, msg types.Message, minISR int, isIdempotent bool, sequenceScope string) (types.AckResponse, error) {
	if rm.isrManager != nil {
		if !rm.isrManager.HasQuorum(topic, partition, minISR) {
			return types.AckResponse{}, fmt.Errorf("insufficient in-sync replicas")
		}
	}

	cmd := types.MessageCommand{
		Topic:          topic,
		Partition:      partition,
		LifecycleEpoch: rm.partitionLifecycleEpoch(topic, partition),
		Messages:       []types.Message{msg},
		Acks:           "-1",
		IsIdempotent:   isIdempotent,
		SequenceScope:  sequenceScope,
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return types.AckResponse{}, err
	}

	return rm.ApplyResponse("MESSAGE", data, 5*time.Second)
}

func (rm *RaftReplicationManager) ReplicateBatchWithQuorum(topic string, partition int, messages []types.Message, minISR int, acks string, isIdempotent bool, sequenceScope string) (types.AckResponse, error) {
	if len(messages) == 0 {
		return types.AckResponse{}, nil
	}

	if rm.isrManager != nil {
		if !rm.isrManager.HasQuorum(topic, partition, minISR) {
			return types.AckResponse{}, fmt.Errorf("insufficient in-sync replicas")
		}
	}

	batchData := types.MessageCommand{
		Topic:          topic,
		Partition:      partition,
		LifecycleEpoch: rm.partitionLifecycleEpoch(topic, partition),
		IsIdempotent:   isIdempotent,
		SequenceScope:  sequenceScope,
		Messages:       messages,
		Acks:           acks,
	}

	data, err := json.Marshal(batchData)
	if err != nil {
		return types.AckResponse{}, err
	}

	return rm.ApplyResponse("MESSAGE", data, 5*time.Second)
}

func (rm *RaftReplicationManager) partitionLifecycleEpoch(topicName string, partition int) uint64 {
	if rm != nil && rm.fsm != nil {
		if metadata := rm.fsm.GetPartitionMetadata(topicName + "-" + strconv.Itoa(partition)); metadata != nil && metadata.LifecycleEpoch != 0 {
			return metadata.LifecycleEpoch
		}
	}
	return topic.InitialLifecycleEpoch
}

func (rm *RaftReplicationManager) ApplyResponse(prefix string, data []byte, timeout time.Duration) (types.AckResponse, error) {
	fullCmd := []byte(fmt.Sprintf("%s:%s", prefix, string(data)))

	future := rm.raft.Apply(fullCmd, timeout)
	if err := future.Error(); err != nil {
		return types.AckResponse{}, err
	}

	response := future.Response()
	if response == nil {
		return types.AckResponse{}, fmt.Errorf("fsm returned nil response")
	}

	resp, ok := response.(types.AckResponse)
	if !ok {
		return types.AckResponse{}, fmt.Errorf("invalid response type")
	}

	return resp, nil
}

func newDurableRaftStore(dataDir string) (*raftboltdb.BoltStore, error) {
	return raftboltdb.NewBoltStore(filepath.Join(dataDir, "raft.db"))
}

func (rm *RaftReplicationManager) Shutdown() (shutdownErr error) {
	rm.StopBackgroundWork()
	if rm.commitStore != nil {
		defer func() {
			shutdownErr = errors.Join(shutdownErr, rm.commitStore.Close())
		}()
	}
	if rm.raft != nil {
		if err := rm.raft.Shutdown().Error(); err != nil {
			shutdownErr = err
		}
	}
	if rm.raftStore != nil {
		if err := rm.raftStore.Close(); err != nil {
			if shutdownErr != nil {
				return fmt.Errorf("raft shutdown failed: %v; store close failed: %w", shutdownErr, err)
			}
			return fmt.Errorf("close raft store: %w", err)
		}
	}
	return shutdownErr
}

// StopBackgroundWork joins all local recovery and ISR work before the server
// closes derived state. Raft remains available until Shutdown is called.
func (rm *RaftReplicationManager) StopBackgroundWork() {
	if rm.backgroundCancel != nil {
		rm.backgroundCancel()
	}
	if owner, ok := rm.isrManager.(interface{ Stop() }); ok {
		owner.Stop()
	}
	rm.backgroundWorkers.Wait()
}

// TransferLeadership asks Raft to hand leadership to an eligible follower
// before this broker shuts down.
func (rm *RaftReplicationManager) TransferLeadership() error {
	if rm == nil || rm.raft == nil || !rm.IsLeader() {
		return nil
	}
	return rm.raft.LeadershipTransfer().Error()
}
