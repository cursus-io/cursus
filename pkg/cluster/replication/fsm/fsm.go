package fsm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/cursus-io/cursus/util/contextlock"
	"github.com/hashicorp/raft"
)

const (
	TopicLifecycleProtocolVersion             = 1
	DistributedCompactionProtocolVersion      = 2
	OffsetReservationsProtocolVersion         = 3
	ReplicaReassignmentProtocolVersion        = 4
	LeaderEpochRecoveryProtocolVersion        = 5
	ReplicaGapRecoveryProtocolVersion         = 6
	TruncateReceiptProtocolVersion            = 7
	TruncateCleanupBoundaryProtocolVersion    = 8
	RetentionTimeProtocolVersion              = 9
	ConsumerHistoryProtocolVersion            = 10
	CooperativeConsumerProtocolVersion        = 11
	ConsumerTransactionHistoryProtocolVersion = 12
	CooperativePartitionGrowthProtocolVersion = 13
	FailureDomainPlacementProtocolVersion     = 14
	BrokerProtocolVersionCurrent              = FailureDomainPlacementProtocolVersion
	// Recovery capabilities are additive and do not raise lifecycle requirements.
	IndexedRecoveryProtocolVersion          = 1
	BootstrapRecoveryProtocolVersion        = 2
	EmptyISRRecoveryProtocolVersion         = 3
	ConsumerEmptyISRRecoveryProtocolVersion = 6
	RecoveryProtocolVersionCurrent          = ConsumerEmptyISRRecoveryProtocolVersion
)

type ReplicationEntry struct {
	Topic     string
	Partition int
	Message   types.Message
	Term      uint64
}

type BrokerInfo struct {
	ID                            string    `json:"id"`
	Addr                          string    `json:"addr"`
	ClientAddr                    string    `json:"client_addr,omitempty"`
	FailureDomain                 string    `json:"failure_domain,omitempty"`
	Status                        string    `json:"status"`
	LastSeen                      time.Time `json:"last_seen"`
	LifecycleProtocol             int       `json:"lifecycle_protocol,omitempty"`
	RecoveryProtocol              int       `json:"recovery_protocol,omitempty"`
	ConsumerRecoveryDefaultMinISR int       `json:"consumer_recovery_default_min_isr,omitempty"`
	// Process-owned readiness for new strict routing activation. Missing legacy
	// registrations are false. This is not a consumer checkpoint or authority.
	ConsumerRoutingReady      bool `json:"consumer_routing_ready,omitempty"`
	PartitionCommitEvidence   bool `json:"partition_commit_evidence,omitempty"`
	PartitionLocalCommit      bool `json:"partition_local_commit,omitempty"`
	PartitionLocalReadmission bool `json:"partition_local_readmission,omitempty"`
	// IncarnationID identifies one broker process lifetime. IncarnationEpoch is
	// assigned durably when that lifetime is first registered, so an older
	// process cannot keep a newer registration alive with heartbeats.
	IncarnationID                string `json:"incarnation_id,omitempty"`
	IncarnationEpoch             uint64 `json:"incarnation_epoch,omitempty"`
	TransactionCoordinatorShards int    `json:"transaction_coordinator_shards,omitempty"`
}

type ProducerSequence struct {
	Epoch int64  `json:"epoch"`
	Seq   uint64 `json:"seq"`
}

type TransactionCoordinatorShard struct {
	Owner string `json:"owner"`
	Epoch int64  `json:"epoch"`
}

type BrokerFSMState struct {
	ConsumerEmptyISRMinISR              int                                            `json:"consumerEmptyISRMinISR,omitempty"`
	ConsumerEmptyISRActivated           bool                                           `json:"consumerEmptyISRActivated,omitempty"`
	ConsumerEmptyISRRevision            uint64                                         `json:"consumerEmptyISRRevision,omitempty"`
	ConsumerDistributedCertificate      *ConsumerPartitionCertificate                  `json:"consumerDistributedCertificate,omitempty"`
	ConsumerEmptyISRConflictAuthority   string                                         `json:"consumerEmptyISRConflictAuthority,omitempty"`
	FailureDomainPlacementActivated     bool                                           `json:"failureDomainPlacementActivated,omitempty"`
	ConsumerTransactionHistoryActivated bool                                           `json:"consumerTransactionHistoryActivated,omitempty"`
	CooperativePartitionGrowthActivated bool                                           `json:"cooperativePartitionGrowthActivated,omitempty"`
	CooperativeConsumerActivated        bool                                           `json:"cooperativeConsumerActivated,omitempty"`
	TopicCleanupBoundaries              map[string]*coordinator.TopicCleanupBoundary   `json:"topicCleanupBoundaries,omitempty"`
	ConsumerHistoryActivated            bool                                           `json:"consumerHistoryActivated,omitempty"`
	RetentionTimeActivated              bool                                           `json:"retentionTimeActivated,omitempty"`
	Version                             int                                            `json:"version"`
	Applied                             uint64                                         `json:"applied"`
	Logs                                map[uint64]*ReplicationEntry                   `json:"logs"`
	Brokers                             map[string]*BrokerInfo                         `json:"brokers"`
	RetiredBrokerIncarnations           map[string][]string                            `json:"retiredBrokerIncarnations,omitempty"`
	PartitionMetadata                   map[string]*PartitionMetadata                  `json:"partitionMetadata"`
	ProducerState                       map[string]map[int]map[string]ProducerSequence `json:"producerState"`
	GroupState                          map[string]*coordinator.GroupStateSnapshot     `json:"groupState,omitempty"`
	ConsumerRecovery                    *coordinator.ConsumerRecoveryEnvelope          `json:"consumerRecovery,omitempty"`
	TransactionState                    map[string]*transaction.Snapshot               `json:"transactionState,omitempty"`
	NextProducerEpoch                   *uint64                                        `json:"nextProducerEpoch,omitempty"`
	TransactionCoordinatorShards        map[int]TransactionCoordinatorShard            `json:"transactionCoordinatorShards,omitempty"`
	TransactionCoordinatorShardCount    int                                            `json:"transactionCoordinatorShardCount,omitempty"`
	OffsetReservationsActivated         bool                                           `json:"offsetReservationsActivated,omitempty"`
	ConsumerMetadataRoutingActivated    bool                                           `json:"consumerMetadataRoutingActivated,omitempty"`
	TopicState                          map[string]*topic.Definition                   `json:"topicState,omitempty"`
}

type BrokerFSM struct {
	consumerEmptyISRMinISR              int
	consumerEmptyISRActivated           bool
	consumerEmptyISRProofDisabled       atomic.Bool
	consumerEmptyISRRevision            uint64
	consumerEmptyISRConflictAuthority   string
	consumerDistributedCertificate      *ConsumerPartitionCertificate
	consumerPartitionWitnesses          map[int]*consumerPartitionLocalWitness
	consumerPartitionWitnessMu          sync.RWMutex
	consumerPartitionFailures           map[int]consumerEmptyISRFailure
	consumerCertifiedReplayProvider     ConsumerCertifiedReplayProvider
	consumerEmptyISRScanMu              sync.Mutex
	consumerEmptyISRReplay              *consumerEmptyISRReplayResult
	consumerEmptyISRCache               *consumerEmptyISRReplayResult // Guarded by consumerEmptyISRScanMu across authority refreshes.
	consumerEmptyISRFailure             consumerEmptyISRFailure
	consumerTransactionHistoryActivated bool
	consumerTransactionHistoryFlag      atomic.Bool
	cooperativePartitionGrowthActivated bool
	failureDomainPlacementActivated     bool
	cooperativeConsumerActivated        bool
	topicCleanupBoundaries              map[string]*coordinator.TopicCleanupBoundary
	consumerHistoryFlag                 atomic.Bool
	consumerHistoryActivated            bool
	retentionTimeFlag                   atomic.Bool
	retentionTimeActivated              bool
	notifiers                           map[string]chan interface{}
	mu                                  sync.RWMutex
	transitionMu                        contextlock.RWMutex
	materializationMu                   contextlock.RWMutex

	logs                      map[uint64]*ReplicationEntry
	brokers                   map[string]*BrokerInfo
	retiredBrokerIncarnations map[string]map[string]struct{}
	partitionMetadata         map[string]*PartitionMetadata
	producerState             map[string]map[int]map[string]ProducerSequence // Topic -> Partition -> ProducerID -> Last Epoch/Seq
	applied                   uint64
	partitionRecoveryPending  bool
	// Raft may replay topic creation and commits after restoring a snapshot.
	// Until that replay finishes, local data beyond the snapshot is not orphaned.
	recoveryReplayPending bool
	// Only FinalizeRecoveredPartitions may open deferred user-topic storage
	// while the replay fence is still held, after the committed target is known.
	recoveryMaterializationReady bool

	tm                                         *topic.TopicManager
	cd                                         *coordinator.Coordinator
	txn                                        *transaction.Manager
	restoredTransactionState                   map[string]*transaction.Snapshot
	transactionRestoreFailure                  string
	restoredNextProducerEpoch                  uint64
	transactionCoordinatorShards               map[int]TransactionCoordinatorShard
	configuredTransactionCoordinatorShardCount int
	transactionCoordinatorShardCount           int
	offsetReservationsActivated                bool
	consumerMetadataRoutingActivated           bool
	transactionCoordinatorChanges              chan []int
	topicState                                 map[string]*topic.Definition
	defaultMinISR                              int
	topicMaterialization                       map[string]TopicMaterializationIssue
	topicMaterializationRuns                   map[string]TopicMaterializationAttempts
	replicaMaterialization                     map[string]ReplicaMaterializationIssue
	partitionCommitStore                       *partitioncommit.Store
	partitionCommitBroker                      string
	partitionLocalCommitReady                  atomic.Bool
}

func NewBrokerFSM(tm *topic.TopicManager, cd *coordinator.Coordinator) *BrokerFSM {
	return NewBrokerFSMWithTransactionCoordinatorShards(tm, cd, transaction.DefaultCoordinatorShardCount)
}

func NewBrokerFSMWithTransactionCoordinatorShards(tm *topic.TopicManager, cd *coordinator.Coordinator, shardCount int) *BrokerFSM {
	if shardCount <= 0 {
		shardCount = transaction.DefaultCoordinatorShardCount
	}
	return &BrokerFSM{
		notifiers:                    make(map[string]chan interface{}),
		logs:                         make(map[uint64]*ReplicationEntry),
		brokers:                      make(map[string]*BrokerInfo),
		retiredBrokerIncarnations:    make(map[string]map[string]struct{}),
		partitionMetadata:            make(map[string]*PartitionMetadata),
		producerState:                make(map[string]map[int]map[string]ProducerSequence),
		topicState:                   make(map[string]*topic.Definition),
		defaultMinISR:                1,
		topicMaterialization:         make(map[string]TopicMaterializationIssue),
		topicMaterializationRuns:     make(map[string]TopicMaterializationAttempts),
		replicaMaterialization:       make(map[string]ReplicaMaterializationIssue),
		transactionCoordinatorShards: make(map[int]TransactionCoordinatorShard),
		configuredTransactionCoordinatorShardCount: shardCount,
		transactionCoordinatorChanges:              make(chan []int, 1),
		tm:                                         tm,
		cd:                                         cd,
	}
}

func (f *BrokerFSM) GetBrokers() []BrokerInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()

	var brokers []BrokerInfo
	for _, broker := range f.brokers {
		brokers = append(brokers, *broker)
	}
	return brokers
}

func (f *BrokerFSM) GetAllPartitionKeys() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()

	keys := make([]string, 0, len(f.partitionMetadata))
	for k := range f.partitionMetadata {
		keys = append(keys, k)
	}
	return keys
}

func (f *BrokerFSM) AppliedIndex() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied
}

func (f *BrokerFSM) HasPendingPartitionRecovery() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.partitionRecoveryPending || f.recoveryReplayPending
}

// BeginRecoveredPartitionReplay protects locally persisted commit boundaries
// while an existing Raft log is replayed without first installing a snapshot.
// The replayed PARTITION_COMMIT commands establish the authoritative boundary;
// FinalizeRecoveredPartitions publishes it after replay reaches the committed
// log target.
func (f *BrokerFSM) BeginRecoveredPartitionReplay() {
	f.mu.Lock()
	f.recoveryReplayPending = true
	f.mu.Unlock()
}

// GetTopicDefinition returns a detached copy of the authoritative replicated
// topic definition, including when node-local materialization is pending.
func (f *BrokerFSM) GetTopicDefinition(name string) (topic.Definition, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	definition := f.topicState[name]
	if definition == nil {
		return topic.Definition{}, false
	}
	return *copyTopicDefinition(definition), true
}

// GetTopicDefinitions returns a detached snapshot of authoritative topic
// definitions for admission checks that must run before a new Raft command is
// committed.
func (f *BrokerFSM) GetTopicDefinitions() []topic.Definition {
	f.mu.RLock()
	defer f.mu.RUnlock()
	definitions := make([]topic.Definition, 0, len(f.topicState))
	for _, definition := range f.topicState {
		if definition != nil {
			definitions = append(definitions, *copyTopicDefinition(definition))
		}
	}
	return definitions
}

func (f *BrokerFSM) SetCoordinator(cd *coordinator.Coordinator) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cd = cd
}

// GetTransactionManager returns the attached manager, including restored state,
// so request handlers can reuse it without replacing recovered transactions.
func (f *BrokerFSM) GetTransactionManager() *transaction.Manager {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.txn
}

func (f *BrokerFSM) SetTransactionManager(txn *transaction.Manager) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txn = txn
	if f.txn != nil && f.restoredTransactionState != nil {
		if err := f.txn.ImportState(f.restoredTransactionState); err != nil {
			f.transactionRestoreFailure = err.Error()
			util.Error("FSM: Rejected deferred restored transactions: %v", err)
			return
		}
		f.transactionRestoreFailure = ""
		util.Info("FSM: Imported %d deferred restored transactions", len(f.restoredTransactionState))
		f.restoredTransactionState = nil
	}
	if f.txn != nil {
		// Restore already validated this bounded watermark. Restore it even if
		// retention left no transactions to import.
		_ = f.txn.RestoreProducerEpochWatermark(f.restoredNextProducerEpoch)
		f.txn.ReconcileCoordinatorEpochs(f.transactionCoordinatorEpochsLocked(), f.effectiveTransactionCoordinatorShardCountLocked())
	}
}

// TransactionRecoveryReadinessError keeps a broker out of service when a
// replicated snapshot could not be installed into the bounded transaction
// manager.
func (f *BrokerFSM) TransactionRecoveryReadinessError() error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.transactionRestoreFailure != "" {
		return fmt.Errorf("transaction state recovery failed: %s", f.transactionRestoreFailure)
	}
	return nil
}

func (f *BrokerFSM) Apply(log *raft.Log) interface{} {
	f.transitionMu.Lock()
	defer f.transitionMu.Unlock()

	data := string(log.Data)
	var reqID string

	// skip prefixs like "MESSAGE:" or "REGISTER:"
	if startIdx := strings.Index(data, "{"); startIdx != -1 {
		jsonData := data[startIdx:]
		dec := json.NewDecoder(strings.NewReader(jsonData))
		var meta struct {
			ReqID string `json:"req_id"`
		}

		if err := dec.Decode(&meta); err != nil {
			if !strings.Contains(data, "REGISTER:") && !strings.Contains(data, "DEREGISTER:") {
				util.Debug("FSM Apply: potential JSON decode issue for req_id (Prefix: %s): %v", data[:startIdx], err)
			}
		} else {
			reqID = meta.ReqID
		}
	}

	var res interface{}
	switch {
	case strings.HasPrefix(data, "FAILURE_DOMAIN_PLACEMENT_ACTIVATE:"):
		res = f.applyFailureDomainPlacementActivation(strings.TrimPrefix(data, "FAILURE_DOMAIN_PLACEMENT_ACTIVATE:"))
	case strings.HasPrefix(data, "COOPERATIVE_CONSUMER_ACTIVATE:"):
		res = f.applyCooperativeConsumerActivation(strings.TrimPrefix(data, "COOPERATIVE_CONSUMER_ACTIVATE:"))
	case strings.HasPrefix(data, "CONSUMER_ROUTING_ACTIVATE:"):
		res = f.applyConsumerRoutingActivation(strings.TrimPrefix(data, "CONSUMER_ROUTING_ACTIVATE:"))
	case strings.HasPrefix(data, "REGISTER:"):
		res = f.applyRegisterCommand(strings.TrimPrefix(data, "REGISTER:"))
	case strings.HasPrefix(data, "BROKER_FAILURE_DOMAIN:"):
		res = f.applyBrokerFailureDomainReport(strings.TrimPrefix(data, "BROKER_FAILURE_DOMAIN:"))
	case strings.HasPrefix(data, "DEREGISTER:"):
		res = f.applyDeregisterCommand(strings.TrimPrefix(data, "DEREGISTER:"))
	case strings.HasPrefix(data, "MESSAGE:"):
		res = f.applyMessageCommand(strings.TrimPrefix(data, "MESSAGE:"))
	case strings.HasPrefix(data, "BATCH:"):
		res = f.applyMessageCommand(strings.TrimPrefix(data, "BATCH:"))
	case strings.HasPrefix(data, "TOPIC:"):
		res = f.applyTopicCommand(strings.TrimPrefix(data, "TOPIC:"))
	case strings.HasPrefix(data, "TOPIC_CONFIG:"):
		res = f.applyTopicConfigCommand(strings.TrimPrefix(data, "TOPIC_CONFIG:"))
	case strings.HasPrefix(data, "TOPIC_DELETE:"):
		res = f.applyTopicDeleteCommand(strings.TrimPrefix(data, "TOPIC_DELETE:"))
	case strings.HasPrefix(data, "TOPIC_TRUNCATE:"):
		res = f.applyTopicTruncateCommand(strings.TrimPrefix(data, "TOPIC_TRUNCATE:"))
	case strings.HasPrefix(data, "PARTITION:"):
		res = f.applyPartitionCommand(strings.TrimPrefix(data, "PARTITION:"))
	case strings.HasPrefix(data, "PARTITION_LOCAL_COMMIT_ACTIVATE:"):
		res = f.applyPartitionLocalCommitActivation(strings.TrimPrefix(data, "PARTITION_LOCAL_COMMIT_ACTIVATE:"), log.Index)
	case strings.HasPrefix(data, "PARTITION_LOCAL_ISR_READMIT:"):
		res = f.applyPartitionLocalReadmission(strings.TrimPrefix(data, "PARTITION_LOCAL_ISR_READMIT:"))
	case strings.HasPrefix(data, "PARTITION_COMMIT:"):
		res = f.applyPartitionCommitCommand(strings.TrimPrefix(data, "PARTITION_COMMIT:"))
	case strings.HasPrefix(data, "REPLICA_REASSIGN:"):
		res = f.applyReplicaReassignmentCommand(strings.TrimPrefix(data, "REPLICA_REASSIGN:"))
	case strings.HasPrefix(data, "ISR_CATCHUP:"):
		res = f.applyISRCatchupCommand(strings.TrimPrefix(data, "ISR_CATCHUP:"))
	case strings.HasPrefix(data, "ISR_CONSUMER_DISTRIBUTED_RECOVER:"):
		res = f.applyConsumerDistributedRecovery(strings.TrimPrefix(data, "ISR_CONSUMER_DISTRIBUTED_RECOVER:"))
	case strings.HasPrefix(data, "ISR_EMPTY_RECOVER:"):
		res = f.applyISREmptyRecoveryCommand(strings.TrimPrefix(data, "ISR_EMPTY_RECOVER:"))
	case strings.HasPrefix(data, "ISR_CONSUMER_DISTRIBUTED_READMIT:"):
		res = f.applyConsumerDistributedReadmissions(strings.TrimPrefix(data, "ISR_CONSUMER_DISTRIBUTED_READMIT:"))
	case strings.HasPrefix(data, "ISR_CONSUMER_READMIT:"):
		res = f.applyConsumerCertifiedReadmission(strings.TrimPrefix(data, "ISR_CONSUMER_READMIT:"))
	case strings.HasPrefix(data, "CONSUMER_EMPTY_ISR_ACTIVATE:"):
		res = f.applyConsumerEmptyISRActivation(strings.TrimPrefix(data, "CONSUMER_EMPTY_ISR_ACTIVATE:"))
	case strings.HasPrefix(data, "CONSUMER_PARTITION_CERTIFICATE:"):
		res = f.applyConsumerPartitionCertificate(strings.TrimPrefix(data, "CONSUMER_PARTITION_CERTIFICATE:"))
	case strings.HasPrefix(data, "CONSUMER_EMPTY_ISR_CONFLICT:"):
		res = f.applyConsumerEmptyISRConflict(strings.TrimPrefix(data, "CONSUMER_EMPTY_ISR_CONFLICT:"))
	case strings.HasPrefix(data, "ISR_QUARANTINE:"):
		res = f.applyISRQuarantineCommand(strings.TrimPrefix(data, "ISR_QUARANTINE:"))
	case strings.HasPrefix(data, "LEADER_ELECTION:"):
		res = f.applyLeaderElectionCommand(strings.TrimPrefix(data, "LEADER_ELECTION:"))
	case strings.HasPrefix(data, "GROUP_SYNC:"):
		res = f.applyGroupSyncCommand(strings.TrimPrefix(data, "GROUP_SYNC:"))
	case strings.HasPrefix(data, "OFFSET_SYNC:"):
		res = f.applyOffsetSyncCommand(strings.TrimPrefix(data, "OFFSET_SYNC:"))
	case strings.HasPrefix(data, "BATCH_OFFSET:"):
		res = f.applyBatchOffsetSyncCommand(strings.TrimPrefix(data, "BATCH_OFFSET:"))
	case strings.HasPrefix(data, "COOPERATIVE_PARTITION_GROWTH_ACTIVATE:"):
		res = f.applyCooperativePartitionGrowthActivation(strings.TrimPrefix(data, "COOPERATIVE_PARTITION_GROWTH_ACTIVATE:"))
	case strings.HasPrefix(data, "CONSUMER_TRANSACTION_HISTORY_ACTIVATE:"):
		res = f.applyConsumerTransactionHistoryActivation(strings.TrimPrefix(data, "CONSUMER_TRANSACTION_HISTORY_ACTIVATE:"))
	case strings.HasPrefix(data, "CONSUMER_HISTORY_ACTIVATE:"):
		res = f.applyConsumerHistoryActivation(strings.TrimPrefix(data, "CONSUMER_HISTORY_ACTIVATE:"))
	case strings.HasPrefix(data, "RETENTION_TIME_ACTIVATE:"):
		res = f.applyRetentionTimeActivation(strings.TrimPrefix(data, "RETENTION_TIME_ACTIVATE:"))
	case strings.HasPrefix(data, "TXN_SYNC:"):
		res = f.applyTransactionSyncCommand(strings.TrimPrefix(data, "TXN_SYNC:"))
	default:
		res = f.handleUnknownCommand(data)
	}

	if reqID != "" {
		f.notify(reqID, res)
	}

	f.mu.Lock()
	f.applied = log.Index
	if f.consumerEmptyISRActivated && changesConsumerEmptyISRAuthority(data) {
		f.consumerEmptyISRRevision = log.Index
	}
	if c := f.consumerDistributedCertificate; c != nil {
		authority, _, err := f.consumerEmptyISRAuthorityLocked()
		if err != nil || c.Authority != authority || authority == f.consumerEmptyISRConflictAuthority {
			f.consumerDistributedCertificate = nil
		}
	}
	f.mu.Unlock()

	return res
}

func (f *BrokerFSM) Restore(rc io.ReadCloser) (restoreErr error) {
	f.transitionMu.Lock()
	defer f.transitionMu.Unlock()

	defer func() {
		if err := rc.Close(); err != nil {
			util.Error("failed to close rc: %v", err)
		}
	}()

	util.Info("Starting FSM restore from snapshot")

	snapshotData, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}
	var header struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(snapshotData, &header); err != nil {
		util.Error("Failed to decode snapshot: %v", err)
		return fmt.Errorf("failed to restore snapshot: %w", err)
	}
	if header.Version != SnapshotVersionCurrent && header.Version != SnapshotVersionProducerEpoch && header.Version != SnapshotVersionLegacyEpoch && header.Version != SnapshotVersionCooperative && header.Version != SnapshotVersionCooperativeRuntime && header.Version != SnapshotVersionTransactionHistory && header.Version != SnapshotVersionCooperativePartitionGrowth && header.Version != SnapshotVersionFailureDomainPlacement && header.Version != SnapshotVersionPartitionLocalCommits && header.Version != SnapshotVersionConsumerEmptyISR {
		return fmt.Errorf("%w: snapshot version %d is not supported; remove all Cursus persistent state and clean bootstrap version %d", ErrUnsupportedRecoveryProtocol, header.Version, SnapshotVersionCurrent)
	}
	var state BrokerFSMState
	if err := decodeStrictJSON(snapshotData, &state); err != nil {
		util.Error("Failed to decode snapshot version %d: %v", header.Version, err)
		return fmt.Errorf("failed to restore snapshot version %d: %w", header.Version, err)
	}
	var localCommit bool
	for _, meta := range state.PartitionMetadata {
		if meta != nil && meta.LocalCommit {
			localCommit = true
			break
		}
	}
	if (state.Version == SnapshotVersionPartitionLocalCommits && !localCommit) ||
		(localCommit && !f.HasPartitionCommitStore()) {
		return fmt.Errorf("%w: partition-local snapshot authority or commit store unavailable", ErrUnsupportedRecoveryProtocol)
	}
	if state.Version != SnapshotVersionPartitionLocalCommits && state.Version != SnapshotVersionConsumerEmptyISR && state.FailureDomainPlacementActivated != (state.Version == SnapshotVersionFailureDomainPlacement) {
		return fmt.Errorf("invalid failure domain placement snapshot activation")
	}
	if state.FailureDomainPlacementActivated {
		if err := validateFailureDomainPlacementBrokers(state.Brokers); err != nil {
			return err
		}
	}
	if state.ConsumerEmptyISRActivated != (state.Version == SnapshotVersionConsumerEmptyISR) || (!state.ConsumerEmptyISRActivated && state.ConsumerEmptyISRMinISR != 0) {
		return fmt.Errorf("invalid consumer empty ISR snapshot activation")
	}
	if state.ConsumerEmptyISRActivated {
		if state.ConsumerEmptyISRMinISR < 1 || !state.ConsumerHistoryActivated || state.ConsumerEmptyISRRevision == 0 || state.ConsumerEmptyISRRevision > state.Applied {
			return fmt.Errorf("invalid consumer empty ISR snapshot authority")
		}
		if err := validateConsumerEmptyISRCapabilities(state.Brokers); err != nil {
			return err
		}
	}
	if state.ConsumerEmptyISRConflictAuthority != "" {
		if !state.ConsumerEmptyISRActivated || validateRecoveryDigest(state.ConsumerEmptyISRConflictAuthority) != nil {
			return fmt.Errorf("invalid consumer empty ISR conflict authority")
		}
	}
	if (state.Version == SnapshotVersionCooperativePartitionGrowth && !state.CooperativePartitionGrowthActivated) ||
		(state.Version < SnapshotVersionCooperativePartitionGrowth && state.CooperativePartitionGrowthActivated) {
		return fmt.Errorf("invalid cooperative partition growth snapshot activation")
	}
	if state.CooperativePartitionGrowthActivated {
		if !state.CooperativeConsumerActivated {
			return fmt.Errorf("cooperative partition growth requires cooperative consumers")
		}
		if err := validateCooperativeBrokers(state.Brokers, CooperativePartitionGrowthProtocolVersion); err != nil {
			return err
		}
	}
	if state.ConsumerTransactionHistoryActivated {
		if state.Version < SnapshotVersionTransactionHistory || !state.ConsumerHistoryActivated {
			return fmt.Errorf("invalid transaction history snapshot activation")
		}
		if err := validateConsumerTransactionHistoryBrokers(state.Brokers); err != nil {
			return err
		}
	}
	if state.ConsumerHistoryActivated {
		if err := validateConsumerHistoryBrokers(state.Brokers); err != nil {
			return err
		}
	}
	if state.CooperativeConsumerActivated {
		if state.Version < SnapshotVersionCooperativeRuntime {
			return fmt.Errorf("%w: cooperative runtime requires snapshot version 13", ErrUnsupportedRecoveryProtocol)
		}
		if err := validateCooperativeConsumerBrokers(state.Brokers); err != nil {
			return err
		}
	}
	if state.RetentionTimeActivated {
		if err := validateRetentionTimeBrokers(state.Brokers); err != nil {
			return err
		}
	}
	util.Info("FSM Restore: Validating snapshot Version %d", state.Version)
	persistedShardCount := state.TransactionCoordinatorShardCount
	if persistedShardCount <= 0 {
		persistedShardCount = f.configuredTransactionCoordinatorShardCount
	}
	if persistedShardCount != f.configuredTransactionCoordinatorShardCount {
		return fmt.Errorf("transaction coordinator shard count mismatch: configured=%d persisted=%d", f.configuredTransactionCoordinatorShardCount, persistedShardCount)
	}
	for shard := range state.TransactionCoordinatorShards {
		if shard < 0 || shard >= persistedShardCount {
			return fmt.Errorf("snapshot version %d contains transaction coordinator shard %d outside configured count %d", state.Version, shard, persistedShardCount)
		}
	}

	restoredTopicState := copyTopicState(state.TopicState)
	if len(restoredTopicState) == 0 && len(state.PartitionMetadata) > 0 {
		return fmt.Errorf("snapshot version %d is missing topic state", state.Version)
	}
	if err := validateSnapshotTopicDefinitionFields(restoredTopicState, state.PartitionMetadata); err != nil {
		return fmt.Errorf("restore topic definitions: %w", err)
	}
	definitions, err := validateTopicState(restoredTopicState, state.PartitionMetadata)
	if err != nil {
		return fmt.Errorf("restore topic definitions: %w", err)
	}
	restoredTopicState = topicStateFromDefinitions(definitions)
	if state.ConsumerDistributedCertificate != nil {
		f.mu.RLock()
		minimum := f.defaultMinISR
		f.mu.RUnlock()
		validator := &BrokerFSM{consumerEmptyISRActivated: state.ConsumerEmptyISRActivated, consumerEmptyISRRevision: state.ConsumerEmptyISRRevision,
			consumerEmptyISRConflictAuthority: state.ConsumerEmptyISRConflictAuthority, consumerEmptyISRMinISR: state.ConsumerEmptyISRMinISR, brokers: state.Brokers, partitionMetadata: state.PartitionMetadata,
			topicState: restoredTopicState, defaultMinISR: minimum}
		if err := validator.validateConsumerPartitionCertificateLocked(state.ConsumerDistributedCertificate); err != nil {
			return fmt.Errorf("restore consumer partition certificate: %w", err)
		}
	}
	if err := validateTopicCleanupBoundaries(state.TopicCleanupBoundaries, restoredTopicState, state.PartitionMetadata); err != nil {
		return err
	}
	if err := coordinator.ValidateConsumerRecoveryEnvelope(state.ConsumerRecovery); err != nil {
		return err
	}
	if err := validateConsumerRecoveryCheckpointTopology(state); err != nil {
		return err
	}
	if err := coordinator.ValidateImportState(state.GroupState); err != nil {
		return fmt.Errorf("restore consumer groups: %w", err)
	}
	if state.Version < SnapshotVersionCooperative {
		for _, group := range state.GroupState {
			if group != nil && group.Cooperative != nil {
				return fmt.Errorf("%w: cooperative ownership requires snapshot version 12", ErrUnsupportedRecoveryProtocol)
			}
		}
	}
	if f.cd != nil {
		if err := f.cd.ValidateConsumerRestoreOrigin(state.ConsumerRecovery); err != nil {
			return err
		}
	}
	if err := transaction.ValidateImportState(state.TransactionState); err != nil {
		return fmt.Errorf("restore transactions: %w", err)
	}
	nextProducerEpoch, err := producerEpochWatermarkForRestore(&state)
	if err != nil {
		return fmt.Errorf("restore transaction epochs: %w", err)
	}
	for _, tx := range state.TransactionState {
		if tx.OffsetReservationsPending && !state.OffsetReservationsActivated {
			return fmt.Errorf("pending offset reservations require durable protocol activation")
		}
	}
	if state.OffsetReservationsActivated {
		for _, broker := range state.Brokers {
			if broker == nil || broker.LifecycleProtocol < OffsetReservationsProtocolVersion {
				return fmt.Errorf("activated offset reservations require broker protocol %d", OffsetReservationsProtocolVersion)
			}
		}
	}
	if state.ConsumerMetadataRoutingActivated {
		if err := validateConsumerRoutingBrokers(state.Brokers); err != nil {
			return err
		}
	}
	f.materializationMu.Lock()
	localDefinitions := []topic.Definition(nil)
	persistedTopicStorage := []string(nil)
	if f.tm != nil {
		localDefinitions = f.tm.ExportDefinitions()
		persistedTopicStorage, err = f.tm.PersistedTopicStorageNames()
		if err != nil {
			f.materializationMu.Unlock()
			return fmt.Errorf("inspect local topic storage before restore: %w", err)
		}
	}

	if f.cd != nil {
		generation := f.cd.BeginConsumerRestore()
		defer func() { f.cd.FinishConsumerRestore(generation, restoreErr) }()
	}
	f.mu.Lock()
	previousMaterialization := f.topicMaterialization

	f.logs = state.Logs
	f.brokers = state.Brokers
	f.retiredBrokerIncarnations = importRetiredBrokerIncarnations(state.RetiredBrokerIncarnations)
	f.partitionMetadata = state.PartitionMetadata
	f.topicState = restoredTopicState
	f.topicCleanupBoundaries = copyTopicCleanupBoundaries(state.TopicCleanupBoundaries)
	f.transactionCoordinatorShardCount = persistedShardCount
	f.consumerTransactionHistoryActivated = state.ConsumerTransactionHistoryActivated
	f.consumerTransactionHistoryFlag.Store(state.ConsumerTransactionHistoryActivated)
	f.consumerHistoryActivated = state.ConsumerHistoryActivated
	f.consumerEmptyISRActivated = state.ConsumerEmptyISRActivated
	f.consumerEmptyISRMinISR = state.ConsumerEmptyISRMinISR
	if state.ConsumerEmptyISRActivated {
		metrics.ConsumerEmptyISRActivated.Set(1)
	} else {
		metrics.ConsumerEmptyISRActivated.Set(0)
	}
	f.consumerEmptyISRRevision = state.ConsumerEmptyISRRevision
	f.consumerEmptyISRConflictAuthority = state.ConsumerEmptyISRConflictAuthority
	f.consumerDistributedCertificate = state.ConsumerDistributedCertificate
	f.consumerHistoryFlag.Store(state.ConsumerHistoryActivated)
	f.cooperativePartitionGrowthActivated = state.CooperativePartitionGrowthActivated
	f.failureDomainPlacementActivated = state.FailureDomainPlacementActivated
	f.cooperativeConsumerActivated = state.CooperativeConsumerActivated
	f.retentionTimeActivated = state.RetentionTimeActivated
	f.retentionTimeFlag.Store(state.RetentionTimeActivated)
	f.offsetReservationsActivated = state.OffsetReservationsActivated
	f.consumerMetadataRoutingActivated = state.ConsumerMetadataRoutingActivated
	f.transactionCoordinatorShards = state.TransactionCoordinatorShards
	if f.transactionCoordinatorShards == nil {
		f.transactionCoordinatorShards = make(map[int]TransactionCoordinatorShard)
	}
	f.reconcileTransactionCoordinatorShardsLocked()
	f.topicMaterialization = make(map[string]TopicMaterializationIssue, len(restoredTopicState))
	f.replicaMaterialization = make(map[string]ReplicaMaterializationIssue)
	now := time.Now()
	for name := range restoredTopicState {
		f.topicMaterialization[name] = TopicMaterializationIssue{
			Topic: name, Operation: TopicMaterializationRestore, PendingSince: now,
		}
	}
	for _, definition := range localDefinitions {
		if definition.Name == config.ConsumerOffsetsTopicName {
			continue
		}
		if restoredTopicState[definition.Name] == nil {
			f.topicMaterialization[definition.Name] = TopicMaterializationIssue{
				Topic: definition.Name, Operation: TopicMaterializationDelete, PendingSince: now,
			}
		}
	}
	for _, name := range persistedTopicStorage {
		if name == config.ConsumerOffsetsTopicName {
			continue
		}
		if restoredTopicState[name] == nil {
			f.topicMaterialization[name] = TopicMaterializationIssue{
				Topic: name, Operation: TopicMaterializationDelete, PendingSince: now,
			}
		}
	}
	for name, issue := range previousMaterialization {
		if name == config.ConsumerOffsetsTopicName {
			continue
		}
		if issue.Operation != TopicMaterializationDelete || restoredTopicState[name] != nil {
			continue
		}
		if issue.PendingSince.IsZero() {
			issue.PendingSince = now
		}
		f.topicMaterialization[name] = issue
	}
	if f.topicMaterializationRuns == nil {
		f.topicMaterializationRuns = make(map[string]TopicMaterializationAttempts)
	}
	f.applied = state.Applied
	f.recoveryReplayPending = true
	f.producerState = state.ProducerState
	if f.producerState == nil {
		f.producerState = make(map[string]map[int]map[string]ProducerSequence)
	}

	if f.logs == nil {
		f.logs = make(map[uint64]*ReplicationEntry)
	}
	if f.brokers == nil {
		f.brokers = make(map[string]*BrokerInfo)
	}
	if f.retiredBrokerIncarnations == nil {
		f.retiredBrokerIncarnations = make(map[string]map[string]struct{})
	}
	if f.partitionMetadata == nil {
		f.partitionMetadata = make(map[string]*PartitionMetadata)
	}
	if f.notifiers == nil {
		f.notifiers = make(map[string]chan interface{})
	}
	if f.transactionCoordinatorChanges == nil {
		f.transactionCoordinatorChanges = make(chan []int, 1)
	}
	if f.cd != nil {
		if err := f.cd.ImportStateWithRecovery(state.GroupState, state.ConsumerRecovery); err != nil {
			f.mu.Unlock()
			f.materializationMu.Unlock()
			return fmt.Errorf("restore consumer groups: %w", err)
		}
		util.Info("FSM Restore: Restored %d consumer groups from snapshot", len(state.GroupState))
	}

	{
		if f.txn != nil {
			if err := f.txn.ImportState(state.TransactionState); err != nil {
				f.mu.Unlock()
				f.materializationMu.Unlock()
				return fmt.Errorf("restore transactions: %w", err)
			}
			util.Info("FSM Restore: Restored %d transactions from snapshot", len(state.TransactionState))
		} else {
			f.restoredTransactionState = state.TransactionState
			if f.restoredTransactionState == nil {
				f.restoredTransactionState = make(map[string]*transaction.Snapshot)
			}
			util.Info("FSM Restore: Deferred %d transactions until transaction manager is attached", len(state.TransactionState))
		}
	}
	f.restoredNextProducerEpoch = nextProducerEpoch
	if f.txn != nil {
		_ = f.txn.RestoreProducerEpochWatermark(nextProducerEpoch)
		f.txn.ReconcileCoordinatorEpochs(f.transactionCoordinatorEpochsLocked(), f.transactionCoordinatorShardCount)
	}

	f.mu.Unlock()
	f.materializationMu.Unlock()
	if err := f.reconcileTopicMaterializations(false); err != nil {
		util.Warn("FSM Restore: Topic materialization pending: %v", err)
	}
	if err := f.reconcileCommittedPartitions(); err != nil {
		return err
	}
	util.Info("FSM restore completed: %d logs, %d brokers, %d partitions", len(state.Logs), len(state.Brokers), len(state.PartitionMetadata))
	return nil
}

func (f *BrokerFSM) reconcileCommittedPartitions() error {
	f.mu.RLock()
	metadata := make(map[string]PartitionMetadata, len(f.partitionMetadata))
	for key, value := range f.partitionMetadata {
		if value != nil {
			metadata[key] = *value
		}
	}
	tm := f.tm
	f.mu.RUnlock()
	if tm == nil {
		return nil
	}
	pending := false
	for key, meta := range metadata {
		if !meta.CommittedHWMKnown {
			return fmt.Errorf("%w: partition %s has no authoritative committed HWM", ErrUnsupportedRecoveryProtocol, key)
		}
		idx := strings.LastIndex(key, "-")
		if idx < 0 {
			continue
		}
		partition, err := strconv.Atoi(key[idx+1:])
		if err != nil {
			continue
		}
		t := tm.GetTopic(key[:idx])
		if t == nil {
			continue
		}
		p, err := t.GetPartition(partition)
		if err == nil {
			if err := p.ReconcileSnapshotHWM(meta.CommittedHWM); err != nil {
				return fmt.Errorf("reconcile committed HWM for %s: %w", key, err)
			}
			pending = pending || p.SnapshotRecoveryPending()
			p.FlushDisk()
		}
	}
	f.mu.Lock()
	f.partitionRecoveryPending = pending
	f.mu.Unlock()
	return nil
}

// FinalizeRecoveredPartitions publishes replayed commit boundaries without
// truncating a local tail that a later Raft commit may still acknowledge.
func (f *BrokerFSM) FinalizeRecoveredPartitions() error {
	f.transitionMu.Lock()
	defer f.transitionMu.Unlock()
	f.mu.Lock()
	replaying := f.recoveryReplayPending
	f.recoveryMaterializationReady = true
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.recoveryMaterializationReady = false
		f.mu.Unlock()
	}()
	// Open only final authoritative definitions, before checking persisted
	// HWM floors. Historical CREATE/TRUNCATE entries must not label or reset
	// files belonging to a subsequently recreated topic instance.
	if replaying {
		if err := f.reconcileTopicMaterializations(false); err != nil {
			util.Warn("FSM: Final topic materialization remains pending: %v", err)
		}
	}

	f.mu.RLock()
	metadata := make(map[string]PartitionMetadata, len(f.partitionMetadata))
	for key, value := range f.partitionMetadata {
		if value != nil {
			metadata[key] = *value
		}
	}
	topicState := copyTopicState(f.topicState)
	pendingDeletes := make(map[string]bool)
	for name, issue := range f.topicMaterialization {
		pendingDeletes[name] = issue.Operation == TopicMaterializationDelete
	}
	tm := f.tm
	f.mu.RUnlock()
	for key, meta := range metadata {
		if meta.LocalCommit {
			f.projectPartitionCommitHWM(key, &meta)
			metadata[key] = meta
		}
	}
	if tm == nil {
		f.mu.Lock()
		f.partitionRecoveryPending = false
		f.recoveryReplayPending = false
		f.mu.Unlock()
		return nil
	}
	pendingBootstraps := make(map[string]bool)
	for _, localDefinition := range tm.ExportDefinitions() {
		localTopic := tm.GetTopic(localDefinition.Name)
		if localTopic == nil {
			continue
		}
		recoveryRelevant := false
		for partitionID := 0; partitionID < localDefinition.Partitions; partitionID++ {
			partition, err := localTopic.GetPartition(partitionID)
			if err == nil && partition.BootstrapPending() {
				pendingBootstraps[fmt.Sprintf("%s-%d", localDefinition.Name, partitionID)] = true
				continue
			}
			if err == nil && !partition.BootstrapPending() && (partition.NextOffset() > 0 || partition.GetHWM() > 0 || partition.SnapshotRecoveryPending()) {
				recoveryRelevant = true
			}
		}
		if !recoveryRelevant {
			continue
		}
		authoritativeDefinition := topicState[localDefinition.Name]
		if authoritativeDefinition == nil {
			if pendingDeletes[localDefinition.Name] {
				continue
			}
			return fmt.Errorf("%w: topic %s has local durable state but no authoritative definition", ErrRecoveredPartitionAuthorityPending, localDefinition.Name)
		}
		for partitionID := authoritativeDefinition.Partitions; partitionID < localDefinition.Partitions; partitionID++ {
			partition, err := localTopic.GetPartition(partitionID)
			if err != nil {
				continue
			}
			if !partition.BootstrapPending() && (partition.NextOffset() > 0 || partition.GetHWM() > 0 || partition.SnapshotRecoveryPending()) {
				return fmt.Errorf(
					"%w: partition %s-%d has local durable state but is outside the authoritative definition",
					ErrRecoveredPartitionAuthorityPending,
					localDefinition.Name,
					partitionID,
				)
			}
		}
		for partitionID := 0; partitionID < authoritativeDefinition.Partitions; partitionID++ {
			partition, err := localTopic.GetPartition(partitionID)
			if err != nil {
				continue
			}
			if partition.BootstrapPending() {
				continue
			}
			key := fmt.Sprintf("%s-%d", localDefinition.Name, partitionID)
			meta, ok := metadata[key]
			if !ok {
				return fmt.Errorf("%w: partition %s has local durable state but no authoritative metadata", ErrRecoveredPartitionAuthorityPending, key)
			}
			if !meta.CommittedHWMKnown {
				return fmt.Errorf("%w: partition %s has no authoritative committed HWM", ErrUnsupportedRecoveryProtocol, key)
			}
			if floor := partition.RecoveryCommittedHWMFloor(); meta.CommittedHWM < floor {
				return fmt.Errorf(
					"%w: partition %s local committed HWM %d is ahead of replayed HWM %d",
					ErrRecoveredPartitionAuthorityPending,
					key,
					floor,
					meta.CommittedHWM,
				)
			}
		}
	}
	for key, meta := range metadata {
		if pendingBootstraps[key] {
			continue
		}
		if !meta.CommittedHWMKnown {
			return fmt.Errorf("%w: partition %s has no authoritative committed HWM", ErrUnsupportedRecoveryProtocol, key)
		}
		idx := strings.LastIndex(key, "-")
		if idx < 0 {
			continue
		}
		partitionID, err := strconv.Atoi(key[idx+1:])
		if err != nil {
			continue
		}
		localTopic := tm.GetTopic(key[:idx])
		if localTopic == nil {
			continue
		}
		partition, err := localTopic.GetPartition(partitionID)
		if err != nil {
			continue
		}
		if partition.BootstrapPending() {
			continue
		}
		if err := partition.FinalizeSnapshotRecovery(meta.CommittedHWM); err != nil {
			return fmt.Errorf("finalize committed HWM for %s: %w", key, err)
		}
		partition.FlushDisk()
	}
	f.mu.Lock()
	f.partitionRecoveryPending = false
	f.recoveryReplayPending = false
	f.mu.Unlock()
	if err := f.reconcileTopicMaterializations(false); err != nil {
		util.Warn("FSM: Topic materialization pending after Raft replay: %v", err)
	}
	return nil
}

// ValidateLocalLeaderLogs prevents a broker from serving as the clean leader
// for a partition whose committed range is missing locally. Followers may be
// below HWM because the background catch-up path can repair them.
func (f *BrokerFSM) ValidateLocalLeaderLogs(brokerID string) error {
	if brokerID == "" {
		return nil
	}
	f.mu.RLock()
	metadata := make(map[string]PartitionMetadata)
	for key, value := range f.partitionMetadata {
		if value != nil && value.Leader == brokerID {
			metadata[key] = *value
		}
	}
	tm := f.tm
	f.mu.RUnlock()
	if tm == nil {
		return nil
	}
	for key, meta := range metadata {
		idx := strings.LastIndex(key, "-")
		if idx < 0 {
			continue
		}
		partitionID, err := strconv.Atoi(key[idx+1:])
		if err != nil {
			continue
		}
		localTopic := tm.GetTopic(key[:idx])
		if localTopic == nil {
			continue
		}
		partition, err := localTopic.GetPartition(partitionID)
		if err != nil {
			continue
		}
		if meta.LocalCommit {
			f.projectPartitionCommitHWM(key, &meta)
			if !meta.CommittedHWMKnown {
				return fmt.Errorf("%w: local leader %s lacks commit evidence for %s", ErrRecoveredPartitionAuthorityPending, brokerID, key)
			}
		}
		if partition.NextOffset() < meta.CommittedHWM {
			if meta.LocalCommit {
				// Open the recovery RPC runtime. Client operations on this
				// partition still require a certified, synchronized ISR cut.
				continue
			}
			return fmt.Errorf("local leader %s is missing committed data for %s: leo=%d hwm=%d", brokerID, key, partition.NextOffset(), meta.CommittedHWM)
		}
		if meta.LocalCommit {
			if _, err := f.VerifyLocalCommitEvidence(context.Background(), key[:idx], partition); err != nil {
				return fmt.Errorf("verify recovered leader partition %s: %w", key, err)
			}
		}
	}
	return nil
}

// Snapshot captures FSM state and rejects consumer groups that Restore cannot
// accept, including live groups whose last activity is still unknown.
func (f *BrokerFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.transitionMu.Lock()
	defer f.transitionMu.Unlock()

	f.mu.RLock()
	defer f.mu.RUnlock()

	logsCopy := make(map[uint64]*ReplicationEntry, len(f.logs))
	for k, v := range f.logs {
		entryCopy := *v
		logsCopy[k] = &entryCopy
	}
	partitionLocalCommits := f.hasPartitionLocalCommitAuthorityLocked("")
	brokersCopy := make(map[string]*BrokerInfo, len(f.brokers))
	for k, v := range f.brokers {
		brokerCopy := *v
		if !f.consumerEmptyISRActivated {
			brokerCopy.ConsumerRecoveryDefaultMinISR = 0
		}
		// Older brokers reject unknown fields in snapshots. Until placement
		// activation advances the snapshot version, processes report labels
		// again after a legacy restore.
		if !f.failureDomainPlacementActivated {
			brokerCopy.FailureDomain = ""
		}
		if !partitionLocalCommits {
			// Live processes re-register after a legacy snapshot. The activation
			// record also supplies the exact attested registrations on replay.
			brokerCopy.PartitionCommitEvidence = false
			brokerCopy.PartitionLocalCommit = false
			brokerCopy.PartitionLocalReadmission = false
		}
		brokersCopy[k] = &brokerCopy
	}
	retiredBrokerIncarnationsCopy := exportRetiredBrokerIncarnations(f.retiredBrokerIncarnations)
	metadataCopy := make(map[string]*PartitionMetadata, len(f.partitionMetadata))
	for k, v := range f.partitionMetadata {
		if !v.CommittedHWMKnown {
			return nil, fmt.Errorf("%w: partition %s has no authoritative committed HWM", ErrUnsupportedRecoveryProtocol, k)
		}
		metaCopy := *v
		if v.Replicas != nil {
			metaCopy.Replicas = make([]string, len(v.Replicas))
			copy(metaCopy.Replicas, v.Replicas)
		}
		if v.ISR != nil {
			metaCopy.ISR = make([]string, len(v.ISR))
			copy(metaCopy.ISR, v.ISR)
		}
		metaCopy.RecoveryReplicas = append([]string(nil), v.RecoveryReplicas...)
		metadataCopy[k] = &metaCopy
	}
	producerStateCopy := make(map[string]map[int]map[string]ProducerSequence, len(f.producerState))
	for topic, partitions := range f.producerState {
		partitionMap := make(map[int]map[string]ProducerSequence, len(partitions))
		for pID, producers := range partitions {
			producerMap := make(map[string]ProducerSequence, len(producers))
			for prodID, seq := range producers {
				producerMap[prodID] = seq
			}
			partitionMap[pID] = producerMap
		}
		producerStateCopy[topic] = partitionMap
	}

	topicStateCopy := copyTopicState(f.topicState)
	if len(topicStateCopy) == 0 && len(metadataCopy) > 0 {
		return nil, fmt.Errorf("snapshot version %d requires durable topic state", SnapshotVersionCurrent)
	}
	definitions, err := validateTopicState(topicStateCopy, metadataCopy)
	if err != nil {
		return nil, fmt.Errorf("snapshot topic definitions: %w", err)
	}
	topicStateCopy = topicStateFromDefinitions(definitions)

	var groupState map[string]*coordinator.GroupStateSnapshot
	var consumerRecovery *coordinator.ConsumerRecoveryEnvelope
	if f.cd != nil {
		groupState, consumerRecovery, err = f.cd.TryExportStateWithRecovery()
		if err != nil {
			if errors.Is(err, coordinator.ErrConsumerSnapshotBusy) {
				metrics.ConsumerSnapshotBusy.Inc()
				metrics.ConsumerSnapshotBusyConsecutive.Inc()
			}
			return nil, fmt.Errorf("snapshot consumer recovery: %w", err)
		}
		if err := coordinator.ValidateImportState(groupState); err != nil {
			return nil, fmt.Errorf("snapshot consumer groups: %w", err)
		}
	}
	transactionState := f.restoredTransactionState
	nextProducerEpoch := f.restoredNextProducerEpoch
	if f.txn != nil {
		transactionState, nextProducerEpoch = f.txn.ExportStateWithProducerEpoch()
	}
	transactionCoordinatorShards := make(map[int]TransactionCoordinatorShard, len(f.transactionCoordinatorShards))
	for shard, ownership := range f.transactionCoordinatorShards {
		transactionCoordinatorShards[shard] = ownership
	}

	util.Debug("Creating FSM snapshot")
	metrics.ConsumerSnapshotBusyConsecutive.Set(0)
	return &BrokerFSMSnapshot{
		consumerEmptyISRActivated:           f.consumerEmptyISRActivated,
		consumerEmptyISRMinISR:              f.consumerEmptyISRMinISR,
		consumerEmptyISRRevision:            f.consumerEmptyISRRevision,
		consumerEmptyISRConflictAuthority:   f.consumerEmptyISRConflictAuthority,
		consumerDistributedCertificate:      f.consumerDistributedCertificate,
		partitionLocalCommits:               partitionLocalCommits,
		failureDomainPlacementActivated:     f.failureDomainPlacementActivated,
		consumerTransactionHistoryActivated: f.consumerTransactionHistoryActivated,
		topicCleanupBoundaries:              f.snapshotTopicCleanupBoundariesLocked(),
		applied:                             f.applied,
		logs:                                logsCopy,
		brokers:                             brokersCopy,
		retiredBrokerIncarnations:           retiredBrokerIncarnationsCopy,
		partitionMetadata:                   metadataCopy,
		producerState:                       producerStateCopy,
		groupState:                          groupState,
		consumerRecovery:                    consumerRecovery,
		transactionState:                    transactionState,
		nextProducerEpoch:                   nextProducerEpoch,
		transactionCoordinatorShards:        transactionCoordinatorShards,
		transactionCoordinatorShardCount:    f.effectiveTransactionCoordinatorShardCountLocked(),
		consumerHistoryActivated:            f.consumerHistoryActivated,
		cooperativePartitionGrowthActivated: f.cooperativePartitionGrowthActivated,
		cooperativeConsumerActivated:        f.cooperativeConsumerActivated,
		retentionTimeActivated:              f.retentionTimeActivated,
		offsetReservationsActivated:         f.offsetReservationsActivated,
		consumerMetadataRoutingActivated:    f.consumerMetadataRoutingActivated,
		topicState:                          topicStateCopy,
	}, nil
}

func (f *BrokerFSM) GetPartitionMetadata(key string) *PartitionMetadata {
	f.mu.RLock()
	metadata := f.getPartitionMetadataLocked(key)
	f.mu.RUnlock()
	if metadata != nil && metadata.LocalCommit {
		f.projectPartitionCommitHWM(key, metadata)
	}
	return metadata
}

func (f *BrokerFSM) getPartitionMetadataLocked(key string) *PartitionMetadata {
	if meta := f.partitionMetadata[key]; meta != nil {
		copy := *meta
		// Deep copy slices to avoid aliasing internal FSM state
		if meta.Replicas != nil {
			copy.Replicas = make([]string, len(meta.Replicas))
			for i, r := range meta.Replicas {
				copy.Replicas[i] = r
			}
		}
		if meta.ISR != nil {
			copy.ISR = make([]string, len(meta.ISR))
			for i, r := range meta.ISR {
				copy.ISR[i] = r
			}
		}
		copy.RecoveryReplicas = append([]string(nil), meta.RecoveryReplicas...)
		return &copy
	}
	return nil
}

func (f *BrokerFSM) GetBroker(id string) *BrokerInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()

	if broker, ok := f.brokers[id]; ok {
		copy := *broker
		return &copy
	}
	return nil
}

func importRetiredBrokerIncarnations(records map[string][]string) map[string]map[string]struct{} {
	result := make(map[string]map[string]struct{}, len(records))
	for brokerID, incarnationIDs := range records {
		for _, incarnationID := range incarnationIDs {
			if incarnationID == "" {
				continue
			}
			if result[brokerID] == nil {
				result[brokerID] = make(map[string]struct{})
			}
			result[brokerID][incarnationID] = struct{}{}
		}
	}
	return result
}

func exportRetiredBrokerIncarnations(records map[string]map[string]struct{}) map[string][]string {
	result := make(map[string][]string, len(records))
	for brokerID, incarnationIDs := range records {
		for incarnationID := range incarnationIDs {
			result[brokerID] = append(result[brokerID], incarnationID)
		}
		sort.Strings(result[brokerID])
	}
	return result
}

func (f *BrokerFSM) RegisterNotifier(reqID string) chan interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()

	ch := make(chan interface{}, 1)
	f.notifiers[reqID] = ch
	return ch
}

func (f *BrokerFSM) UnregisterNotifier(reqID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.notifiers, reqID)
}

func (f *BrokerFSM) notify(reqID string, res interface{}) {
	f.mu.RLock()
	ch, ok := f.notifiers[reqID]
	f.mu.RUnlock()

	if ok {
		select {
		case ch <- res:
		default:
		}
	}
}
