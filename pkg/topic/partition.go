package topic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/cursus-io/cursus/util/contextlock"
)

var ErrReplicaOffsetGap = errors.New("replica offset gap")

var ErrReplicaOffsetConflict = errors.New("replica offset conflict")

// producerEntry tracks the last producer epoch, sequence number, and activity time for a producer.
type producerEntry struct {
	lastEpoch int64
	lastSeq   uint64
	lastSeen  time.Time
}

type stagedProducerEntry struct {
	lastEpoch int64
	lastSeq   uint64
}

// PartitionOffsetRange describes the retained and committed offsets for a partition.
// Latest is the next readable committed offset, capped by the flushed disk tail.
type PartitionOffsetRange struct {
	Earliest uint64
	Latest   uint64
	LEO      uint64
	HWM      uint64
}

type TransactionDecisionResolver interface {
	TransactionDecision(transactionalID string, epoch int64) (state string, known bool)
}

type transactionCoordinatorEpochResolver interface {
	TransactionDecisionWithCoordinatorEpoch(transactionalID string, epoch int64) (state string, coordinatorEpoch int64, known bool)
}

// Partition handles messages for one shard of a topic.
type Partition struct {
	appendTimeSeeded           bool
	retentionTimeEnabled       bool
	retentionTimeGate          func() bool // set before serving requests, protected by mu
	retentionClock             func() time.Time
	retentionClockAnchor       time.Time
	lastAppendTimeMS           int64
	bootstrapPrepared          bool               // recoveryMu
	checkpointDirectorySync    func(string) error // configured before starting a bootstrap session
	id                         int
	topic                      string
	messageNotifyMu            sync.Mutex
	messageGeneration          uint64
	messageNotifyCh            chan struct{}
	LEO                        atomic.Uint64
	HWM                        uint64
	hwmAuthoritative           bool
	replicaVerified            bool
	replicaWitness             *ReplicaCatchupWitness
	replicaAttempt             uint64
	distributed                bool
	flushSyncOnAck             bool
	mu                         contextlock.RWMutex
	reconcileMu                contextlock.RWMutex
	eventIDGeneration          atomic.Uint64
	eventIDs                   committedEventIDIndex
	visibilityMu               contextlock.RWMutex
	visibilityGeneration       uint64
	bootstrapPending           atomic.Bool
	rollbackPending            atomic.Bool
	rollbackErr                error                   // recoveryMu; only rollback failures
	rollbackCheckpointRetry    *replicaCheckpointRetry // reconcileMu; completed legacy repair awaiting checkpoints
	bootstrapMetadata          *disk.BootstrapMetadata // recoveryMu
	bootstrapAttemptErr        error                   // recoveryMu
	bootstrapLifecycle         uint64                  // recoveryMu
	bootstrapDefinitionKnown   bool                    // recoveryMu
	producerMaintenanceOnce    sync.Once
	recoveryMu                 sync.RWMutex
	recoveryErr                error
	txnRecoveryErr             error
	producerRecoveryErr        error
	reconciliationErr          error
	reconciliationRevision     uint64
	snapshotRecovery           bool
	recoveryCheckpointHWM      uint64
	recoverySnapshotHWM        uint64
	dh                         types.StorageHandler
	closed                     bool
	streamManager              StreamManager
	hwmCheckpointPath          string
	hwmCheckpointCh            chan struct{}
	hwmCheckpointMu            contextlock.RWMutex
	hwmCheckpointWG            sync.WaitGroup
	hwmCheckpointSaved         *hwmCheckpoint // protected by hwmCheckpointMu
	hwmCheckpointStrict        bool           // protected by hwmCheckpointMu
	hwmCheckpointWarning       checkpointWarning
	checkpointIO               checkpointFileIO
	producerStatePath          string
	producerStateCh            chan struct{}
	producerStateMu            sync.RWMutex
	producerCheckpointMu       contextlock.RWMutex
	producerCheckpointSaved    *producerStateCheckpoint // protected by producerCheckpointMu
	producerCheckpointStrict   bool                     // protected by producerCheckpointMu
	producerStateWG            sync.WaitGroup
	producerState              sync.Map // map[string]*producerEntry
	producerStateIndex         map[string]producerStateCheckpointEntry
	producerStateCoveredOffset uint64
	isIdempotent               bool
	producerStateTTL           time.Duration
	txnMarkerMu                sync.RWMutex
	txnResolver                TransactionDecisionResolver
	txnResolverRevision        uint64 // txnMarkerMu; saturated revisions cannot certify decisions
	txnEvidenceRevision        uint64 // txnMarkerMu; fences live marker/open/floor evidence
	txnMarkers                 map[transactionMarkerKey]transactionMarkerInfo
	txnOpenOffsets             map[transactionMarkerKey]uint64
	txnRetentionFloor          uint64
	closeCh                    chan struct{}
}

func (p *Partition) SetTransactionDecisionResolver(resolver TransactionDecisionResolver) {
	p.txnMarkerMu.Lock()
	if p.txnResolverRevision != math.MaxUint64 {
		p.txnResolverRevision++
	}
	p.advanceTransactionEvidenceRevisionLocked()
	p.txnResolver = resolver
	for key, marker := range p.txnMarkers {
		if !marker.hasOpenOffset || marker.offset <= marker.openOffset {
			continue
		}
		if transactionDecisionMatchesMarker(key, marker, resolver) {
			if offset, exists := p.txnOpenOffsets[key]; exists && offset < marker.offset {
				delete(p.txnOpenOffsets, key)
			}
		} else {
			if offset, exists := p.txnOpenOffsets[key]; !exists || offset < marker.offset {
				p.txnOpenOffsets[key] = marker.openOffset
			}
		}
	}
	p.txnMarkerMu.Unlock()
}

func (p *Partition) SetDistributedCompactionGate(gate func(topic string, partition int) (bool, string)) {
	setter, ok := p.dh.(interface {
		SetDistributedCompactionGate(func() (bool, string))
	})
	if !ok {
		return
	}
	setter.SetDistributedCompactionGate(func() (bool, string) {
		p.mu.RLock()
		closed := p.closed
		hwm := p.HWM
		p.mu.RUnlock()
		if closed {
			return false, "partition_closed"
		}
		if leo := p.LEO.Load(); leo != hwm {
			return false, "local_uncommitted_tail"
		}
		if gate == nil {
			return false, "cluster_gate_unavailable"
		}
		return gate(p.topic, p.id)
	})
}

// NewPartition creates a partition instance.
// Durable storage adapters must retain checkpoint and pending-install recovery,
// even when they wrap the concrete disk handler with additional capabilities.
type durablePartitionStorage interface {
	types.StorageHandler
	PendingBootstrap() (*disk.BootstrapMetadata, error)
	SetOnSync(func(uint64))
}

func NewPartition(id int, topic string, dh types.StorageHandler, sm StreamManager, cfg *config.Config) *Partition {
	// Storage exposes the next assignable offset, not the last record offset.
	initialOffset := dh.GetLatestOffset()

	flushSyncOnAck := true
	if cfg != nil && cfg.EnabledDistribution {
		flushSyncOnAck = cfg.FlushSyncOnAck
	}
	p := &Partition{
		retentionTimeEnabled: cfg != nil && cfg.RetentionTimeEnabled,
		retentionClockAnchor: time.Now(),
		id:                   id,
		topic:                topic,
		dh:                   dh,
		streamManager:        sm,
		messageNotifyCh:      make(chan struct{}),
		closeCh:              make(chan struct{}),
		txnMarkers:           make(map[transactionMarkerKey]transactionMarkerInfo),
		txnOpenOffsets:       make(map[transactionMarkerKey]uint64),
		producerStateIndex:   make(map[string]producerStateCheckpointEntry),
		producerStateTTL:     producerStateTTLFromConfig(cfg),
		hwmAuthoritative:     cfg == nil || !cfg.EnabledDistribution,
		distributed:          cfg != nil && cfg.EnabledDistribution,
		flushSyncOnAck:       flushSyncOnAck,
	}

	p.LEO.Store(initialOffset)
	p.HWM = initialOffset
	if setter, ok := dh.(interface {
		SetRetentionGuard(func() (uint64, func(), error))
	}); ok {
		// Construction restores HWM and transaction state without p.mu. Publish
		// the deletion guard only after that state is complete.
		setter.SetRetentionGuard(func() (uint64, func(), error) { return 0, nil, fmt.Errorf("partition recovery initializing") })
		defer setter.SetRetentionGuard(p.lockRetentionBoundary)
	}

	if handler, ok := dh.(durablePartitionStorage); ok {
		p.hwmCheckpointPath = hwmCheckpointPath(handler, id)
		p.hwmCheckpointCh = make(chan struct{}, 1)
		p.producerStatePath = producerStateCheckpointPath(handler, id)
		p.producerStateCh = make(chan struct{}, 1)
		pending, pendingErr := handler.PendingBootstrap()
		if pendingErr != nil {
			p.setRecoveryError(fmt.Errorf("read pending bootstrap: %w", pendingErr))
			p.bootstrapPending.Store(true)
		} else if pending != nil {
			p.bootstrapMetadata = pending
			p.bootstrapPending.Store(true)
		}
		if p.BootstrapPending() {
			p.HWM = 0
			p.hwmAuthoritative = false
			handler.SetOnSync(func(uint64) { p.NotifyNewMessage() })
			p.hwmCheckpointWG.Add(1)
			go p.runHWMCheckpointLoop()
			return p
		}
		durableTail := handler.GetAbsoluteOffset()
		if persistedHWM, ok, versioned := loadHWMCheckpoint(p.hwmCheckpointPath); ok {
			if persistedHWM > durableTail {
				if p.distributed {
					util.Warn("fencing distributed partition with HWM checkpoint %s ahead of durable tail: hwm=%d tail=%d", p.hwmCheckpointPath, persistedHWM, durableTail)
					p.HWM = 0
					p.hwmAuthoritative = false
				} else {
					util.Warn("clamping HWM checkpoint %s from %d to durable tail %d", p.hwmCheckpointPath, persistedHWM, durableTail)
					p.HWM = durableTail
				}
			} else {
				p.HWM = persistedHWM
				if versioned {
					p.hwmCheckpointSaved = &hwmCheckpoint{Version: hwmCheckpointVersion, HWM: persistedHWM}
				}
				if p.distributed {
					p.hwmAuthoritative = versioned
				}
			}
		} else {
			if p.distributed {
				p.HWM = 0
				p.hwmAuthoritative = false
			} else {
				p.HWM = durableTail
			}
		}
		if !p.distributed {
			// A standalone append has no separate replication commit decision.
			// Its async checkpoint can lag acknowledged, synced records after
			// a crash. Recover visibility from the validated log instead; the
			// transaction index below still gates unresolved transactions.
			p.HWM = durableTail
		}
		handler.SetOnSync(func(uint64) { p.NotifyNewMessage() })
	}

	if p.hwmCheckpointCh != nil {
		p.hwmCheckpointWG.Add(1)
		go p.runHWMCheckpointLoop()
	}
	if p.producerStateCh != nil {
		p.loadProducerStateCheckpoint()
	}
	if _, ok := dh.(durablePartitionStorage); ok {
		if err := p.rebuildTransactionMarkerIndex(); err != nil {
			p.txnRecoveryErr = fmt.Errorf("rebuild transaction visibility index: %w", err)
		}
	}

	return p
}

func (p *Partition) setRecoveryError(err error) {
	if err == nil {
		return
	}
	p.recoveryMu.Lock()
	p.recoveryErr = errors.Join(p.recoveryErr, err)
	p.recoveryMu.Unlock()
}

func (p *Partition) RecoveryError() error {
	p.recoveryMu.RLock()
	defer p.recoveryMu.RUnlock()
	return errors.Join(p.recoveryErr, p.txnRecoveryErr, p.producerRecoveryErr, p.reconciliationErr, p.bootstrapErrorLocked(), p.rollbackErrorLocked())
}

// UncertainPartitionCommit identifies an append whose Raft PARTITION_COMMIT
// reply was lost. The original replication fence is retained so a later
// metadata scan can distinguish an applied commit from a safely fenced one.
type UncertainPartitionCommit struct {
	Cause          error
	Leader         string
	LeaderEpoch    int
	LifecycleEpoch uint64
	PartitionCount int
	TargetHWM      uint64
}

func (e *UncertainPartitionCommit) Error() string {
	if e == nil {
		return "uncertain partition commit"
	}
	return fmt.Sprintf(
		"partition commit outcome unresolved: leader=%s leader_epoch=%d lifecycle_epoch=%d partition_count=%d target_hwm=%d: %v",
		e.Leader, e.LeaderEpoch, e.LifecycleEpoch, e.PartitionCount, e.TargetHWM, e.Cause,
	)
}

func (e *UncertainPartitionCommit) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// PendingPartitionCommit identifies the exact reconciliation marker observed by
// a metadata scan. Its private marker prevents a later repair from clearing a
// different recovery failure installed after the scan.
type PendingPartitionCommit struct {
	UncertainPartitionCommit
	marker error
}

// PendingPartitionCommitState returns the uncertain commit currently owning
// the reconciliation fence together with its exact marker identity.
func (p *Partition) PendingPartitionCommitState() (PendingPartitionCommit, bool) {
	p.recoveryMu.RLock()
	defer p.recoveryMu.RUnlock()
	var pending *UncertainPartitionCommit
	if !errors.As(p.reconciliationErr, &pending) || pending == nil {
		return PendingPartitionCommit{}, false
	}
	return PendingPartitionCommit{UncertainPartitionCommit: *pending, marker: p.reconciliationErr}, true
}

// MarkReconciliationPending fences leader appends after a failed tail repair.
func (p *Partition) MarkReconciliationPending(err error) {
	if err == nil {
		return
	}
	_ = p.markReconciliationPending(err)
}

func (p *Partition) markReconciliationPending(err error) error {
	p.recoveryMu.Lock()
	marker := fmt.Errorf("committed HWM reconciliation pending: %w", err)
	p.reconciliationErr = marker
	if p.reconciliationRevision == math.MaxUint64 {
		p.recoveryErr = errors.Join(p.recoveryErr, errors.New("reconciliation revision exhausted"))
		p.recoveryMu.Unlock()
		return marker
	}
	p.reconciliationRevision++
	p.recoveryMu.Unlock()
	return marker
}

// MarkUncertainPartitionCommit installs a typed fence and returns its exact
// identity for a later commit-completion repair.
func (p *Partition) MarkUncertainPartitionCommit(commit UncertainPartitionCommit) PendingPartitionCommit {
	marker := p.markReconciliationPending(&commit)
	return PendingPartitionCommit{UncertainPartitionCommit: commit, marker: marker}
}

// ReconciliationError reports whether leader appends are waiting for tail repair.
func (p *Partition) ReconciliationError() error {
	p.recoveryMu.RLock()
	defer p.recoveryMu.RUnlock()
	return p.reconciliationErr
}

func (p *Partition) hwmReadinessError() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.hwmReadinessErrorLocked()
}

func (p *Partition) hwmReadinessErrorLocked() error {
	if p.BootstrapPending() || (p.distributed && !p.hwmAuthoritative) {
		return types.ErrCommittedHWMUnavailable
	}
	return nil
}

func (p *Partition) HWMKnown() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return !p.BootstrapPending() && (!p.distributed || p.hwmAuthoritative)
}

func (p *Partition) validateProducerMessage(msg *types.Message) (bool, error) {
	return p.validateProducerMessageWithStage(msg, nil, false)
}

func (p *Partition) validateProducerMessageWithStage(msg *types.Message, staged map[string]stagedProducerEntry, force bool) (bool, error) {
	if !p.isIdempotent && !force {
		return false, nil
	}
	if msg.ProducerID == "" {
		return false, nil
	}
	if msg.SeqNum == 0 {
		if force {
			return false, fmt.Errorf("idempotency error: producer %s must set seqNum > 0", msg.ProducerID)
		}
		// SeqNum == 0 means a non-transactional producer did not explicitly set a sequence number;
		// skip dedup to avoid incorrectly rejecting every message after the first.
		return false, nil
	}

	if staged != nil {
		if entry, ok := staged[msg.ProducerID]; ok {
			return p.validateAgainstProducerState(msg, entry.lastEpoch, entry.lastSeq, true)
		}
	}

	if val, ok := p.producerState.Load(msg.ProducerID); ok {
		entry := val.(*producerEntry)
		return p.validateAgainstProducerState(msg, entry.lastEpoch, entry.lastSeq, true)
	}

	if recovered, ok := p.lookupProducerState(msg.ProducerID); ok {
		p.producerState.Store(msg.ProducerID, &producerEntry{
			lastEpoch: recovered.Epoch,
			lastSeq:   recovered.Seq,
			lastSeen:  time.Now(),
		})
		return p.validateAgainstProducerState(msg, recovered.Epoch, recovered.Seq, true)
	}

	if msg.SeqNum != 1 && (p.topic != config.ConsumerOffsetsTopicName || !types.IsEpochSequencedConsumerControl(*msg)) {
		return false, fmt.Errorf("idempotency error: first message for producer %s must have seqNum 1, got %d", msg.ProducerID, msg.SeqNum)
	}

	return false, nil
}

func (p *Partition) lookupProducerState(producerID string) (producerStateCheckpointEntry, bool) {
	p.producerStateMu.RLock()
	defer p.producerStateMu.RUnlock()
	entry, ok := p.producerStateIndex[producerID]
	return entry, ok
}

func (p *Partition) validateAgainstProducerState(msg *types.Message, lastEpoch int64, lastSeq uint64, allowDuplicate bool) (bool, error) {
	if msg.Epoch < lastEpoch {
		return false, fmt.Errorf("stale_producer_epoch producer=%s current=%d got=%d", msg.ProducerID, lastEpoch, msg.Epoch)
	}
	if msg.Epoch == lastEpoch {
		if allowDuplicate && msg.SeqNum <= lastSeq {
			metrics.SeqNumDuplicateTotal.WithLabelValues(p.topic, fmt.Sprintf("%d", p.id)).Inc()
			return true, nil
		}
		if msg.SeqNum != lastSeq+1 && (p.topic != config.ConsumerOffsetsTopicName || !types.IsEpochSequencedConsumerControl(*msg)) {
			return false, fmt.Errorf("idempotency gap for producer %s: expected %d, got %d", msg.ProducerID, lastSeq+1, msg.SeqNum)
		}
		return false, nil
	}
	if msg.SeqNum != 1 && (p.topic != config.ConsumerOffsetsTopicName || !types.IsEpochSequencedConsumerControl(*msg)) {
		return false, fmt.Errorf("idempotency error: first message in new producer epoch for producer %s must have seqNum 1, got %d", msg.ProducerID, msg.SeqNum)
	}
	return false, nil
}

func (p *Partition) updateProducerState(msg *types.Message, offset uint64) {
	p.updateProducerStateWithMode(msg, false, offset)
}

func (p *Partition) updateProducerStateWithMode(msg *types.Message, force bool, offset uint64) {
	if (!p.isIdempotent && !force) || msg.ProducerID == "" {
		return
	}
	if msg.SeqNum > 0 {
		if val, ok := p.producerState.Load(msg.ProducerID); ok {
			entry := val.(*producerEntry)
			if msg.Epoch == entry.lastEpoch && msg.SeqNum > entry.lastSeq+1 {
				gap := msg.SeqNum - entry.lastSeq - 1
				metrics.SeqNumGapTotal.WithLabelValues(p.topic, fmt.Sprintf("%d", p.id), msg.ProducerID).Add(float64(gap))
				util.Warn("Partition %d: seqNum gap detected for producer %s: expected %d, got %d (gap=%d)",
					p.id, msg.ProducerID, entry.lastSeq+1, msg.SeqNum, gap)
			}
		}
	}
	p.producerState.Store(msg.ProducerID, &producerEntry{
		lastEpoch: msg.Epoch,
		lastSeq:   msg.SeqNum,
		lastSeen:  time.Now(),
	})
	if msg.SeqNum > 0 {
		p.producerStateMu.Lock()
		p.producerStateIndex[msg.ProducerID] = producerStateCheckpointEntry{Epoch: msg.Epoch, Seq: msg.SeqNum, Offset: offset}
		p.producerStateMu.Unlock()
	}
	p.signalProducerStateCheckpoint()
}

// Enqueue pushes a message into the partition queue.
func (p *Partition) Enqueue(msg types.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.RecoveryError(); err != nil {
		return fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		return err
	}
	if p.closed {
		util.Warn("⚠️ Partition closed, dropping message [partition-%d]", p.id)
		return fmt.Errorf("partition %d is closed", p.id)
	}

	duplicate, err := p.validateProducerMessage(&msg)
	if err != nil {
		util.Warn("Partition %d: rejecting message from producer %s: %v", p.id, msg.ProducerID, err)
		return err
	}
	if duplicate {
		util.Debug("Partition %d: skipping duplicate message from producer %s (epoch %d seq %d)", p.id, msg.ProducerID, msg.Epoch, msg.SeqNum)
		return nil
	}

	if err := p.stampAppendTimeLocked(&msg); err != nil {
		return err
	}
	offset, err := p.dh.AppendMessage(p.topic, p.id, &msg)
	if err != nil {
		util.Error("❌ Failed to enqueue message to disk [partition-%d]: %v", p.id, err)
		return err
	}

	p.updateProducerState(&msg, offset)
	msg.Offset = offset
	p.indexTransactionMessage(msg)
	p.LEO.Store(offset + 1)
	p.setHWMLocked(offset + 1)

	p.NotifyNewMessage()
	return nil
}

func (p *Partition) EnqueueSync(msg types.Message) error {
	return p.enqueueSync(msg, false)
}

func (p *Partition) EnqueueSyncIdempotent(msg types.Message) error {
	return p.enqueueSync(msg, true)
}

func (p *Partition) enqueueSync(msg types.Message, forceIdempotent bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.RecoveryError(); err != nil {
		return fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}

	duplicate, err := p.validateProducerMessageWithStage(&msg, nil, forceIdempotent)
	if err != nil {
		return err
	}
	if duplicate {
		util.Debug("Partition %d: skipping duplicate message from producer %s (epoch %d seq %d)", p.id, msg.ProducerID, msg.Epoch, msg.SeqNum)
		return nil
	}

	if err := p.stampAppendTimeLocked(&msg); err != nil {
		return err
	}
	offset, err := p.dh.AppendMessageSync(p.topic, p.id, &msg)
	if err != nil {
		return fmt.Errorf("disk write failed: %w", err)
	}

	p.updateProducerStateWithMode(&msg, forceIdempotent, offset)
	msg.Offset = offset
	p.indexTransactionMessage(msg)
	p.LEO.Store(offset + 1)
	p.setHWMLocked(offset + 1)

	p.NotifyNewMessage()
	return nil
}
func batchHasTransactionalMessages(msgs []types.Message) bool {
	for _, msg := range msgs {
		if msg.TransactionalID != "" {
			return true
		}
	}
	return false
}

// EnqueueBatchSync pushes multiple messages into the partition queue synchronously.
func (p *Partition) EnqueueBatchSync(msgs []types.Message) error {
	return p.EnqueueBatchSyncWithMode(msgs, false)
}

// EnqueueBatchSyncWithMode durably appends a standalone batch and can enforce
// producer sequencing even when the topic itself is not idempotent.
func (p *Partition) EnqueueBatchSyncWithMode(msgs []types.Message, forceIdempotent bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if err := p.RecoveryError(); err != nil {
		return fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}
	if p.id > math.MaxInt32 {
		return fmt.Errorf("partition ID %d exceeds int32 range", p.id)
	}

	durable, supportsDurableBatch := p.dh.(types.DurableBatchStorage)
	if !supportsDurableBatch {
		// Preserve compatibility for lightweight alternate storage. Production
		// DiskHandler always takes the single-sync batch path below.
		for i := range msgs {
			duplicate, err := p.validateProducerMessageWithStage(&msgs[i], nil, forceIdempotent)
			if err != nil {
				return err
			}
			if duplicate {
				continue
			}
			if err := p.stampAppendTimeLocked(&msgs[i]); err != nil {
				return err
			}
			offset, err := p.dh.AppendMessageSync(p.topic, p.id, &msgs[i])
			if err != nil {
				p.NotifyNewMessage()
				return fmt.Errorf("disk write failed for partition %d: %w", p.id, err)
			}
			p.updateProducerStateWithMode(&msgs[i], forceIdempotent, offset)
			msgs[i].Offset = offset
			p.indexTransactionMessage(msgs[i])
			p.LEO.Store(offset + 1)
			p.setHWMLocked(offset + 1)
		}
		p.NotifyNewMessage()
		return nil
	}

	partitionID := int32(p.id) // #nosec G115 -- validated above.
	nextOffset := p.LEO.Load()
	pending := make([]int, 0, len(msgs))
	diskBatch := make([]types.DiskMessage, 0, len(msgs))
	staged := make(map[string]stagedProducerEntry)
	effectiveIdempotent := forceIdempotent || batchHasTransactionalMessages(msgs)
	for i := range msgs {
		duplicate, err := p.validateProducerMessageWithStage(&msgs[i], staged, effectiveIdempotent)
		if err != nil {
			return err
		}
		if duplicate {
			continue
		}
		if effectiveIdempotent && msgs[i].ProducerID != "" && msgs[i].SeqNum > 0 {
			staged[msgs[i].ProducerID] = stagedProducerEntry{lastEpoch: msgs[i].Epoch, lastSeq: msgs[i].SeqNum}
		}
		if err := p.stampAppendTimeLocked(&msgs[i]); err != nil {
			return err
		}
		stagedMessage := msgs[i]
		stagedMessage.Offset = nextOffset
		diskMessage := diskMessageFromMessage(p.topic, partitionID, stagedMessage)
		serialized, err := util.SerializeDiskMessage(diskMessage)
		if err != nil {
			return fmt.Errorf("serialize message at index %d: %w", i, err)
		}
		if len(serialized) > disk.MaxMessageSize {
			return fmt.Errorf("message at index %d exceeds maximum size: %d > %d", i, len(serialized), disk.MaxMessageSize)
		}
		pending = append(pending, i)
		diskBatch = append(diskBatch, diskMessage)
		nextOffset++
	}
	if len(diskBatch) == 0 {
		return nil
	}
	if err := durable.WriteBatchSync(diskBatch); err != nil {
		return fmt.Errorf("durable standalone batch write failed: %w", err)
	}
	for batchIndex, messageIndex := range pending {
		offset := diskBatch[batchIndex].Offset
		msgs[messageIndex].Offset = offset
		p.updateProducerStateWithMode(&msgs[messageIndex], effectiveIdempotent, offset)
		p.indexTransactionMessage(msgs[messageIndex])
	}
	p.LEO.Store(nextOffset)
	p.setHWMLocked(nextOffset)
	p.NotifyNewMessage()
	return nil
}

// EnqueueBatch pushes multiple messages into the partition queue asynchronously.
func (p *Partition) EnqueueBatch(msgs []types.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.RecoveryError(); err != nil {
		return fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}

	for i := range msgs {
		duplicate, err := p.validateProducerMessage(&msgs[i])
		if err != nil {
			return err
		}
		if duplicate {
			util.Debug("Partition %d: skipping duplicate message from producer %s (epoch %d seq %d) in batch", p.id, msgs[i].ProducerID, msgs[i].Epoch, msgs[i].SeqNum)
			continue
		}

		if err := p.stampAppendTimeLocked(&msgs[i]); err != nil {
			return err
		}
		offset, err := p.dh.AppendMessage(p.topic, p.id, &msgs[i])
		if err != nil {
			p.NotifyNewMessage()
			return fmt.Errorf("batch enqueue failed at index %d: %w", i, err)
		}

		p.updateProducerState(&msgs[i], offset)
		msgs[i].Offset = offset
		p.indexTransactionMessage(msgs[i])
		p.LEO.Store(offset + 1)
		p.setHWMLocked(offset + 1)
	}
	p.NotifyNewMessage()
	return nil
}

// EnqueueBatchLeader appends messages and updates LEO, but does NOT update HWM.
// Used by the partition leader in cluster mode. HWM is updated separately after
// successful replication, ensuring consumers never read unreplicated messages.
func (p *Partition) EnqueueBatchLeader(msgs []types.Message) error {
	return p.EnqueueBatchLeaderWithMode(msgs, false)
}

// EnqueueBatchLeaderWithMode appends leader records without advancing HWM and
// can enforce producer sequencing for request-level idempotence.
func (p *Partition) EnqueueBatchLeaderWithMode(msgs []types.Message, forceIdempotent bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.RecoveryError(); err != nil {
		return fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}
	if p.id > math.MaxInt32 {
		return fmt.Errorf("partition ID %d exceeds int32 range", p.id)
	}
	partitionID := int32(p.id) // #nosec G115 -- p.id is validated against math.MaxInt32 before narrowing.

	type pendingLeaderMessage struct {
		index int
	}

	nextOffset := p.LEO.Load()
	pending := make([]pendingLeaderMessage, 0, len(msgs))
	diskBatch := make([]types.DiskMessage, 0, len(msgs))
	staged := make(map[string]stagedProducerEntry)
	forceIdempotent = forceIdempotent || batchHasTransactionalMessages(msgs)

	for i := range msgs {
		duplicate, err := p.validateProducerMessageWithStage(&msgs[i], staged, forceIdempotent)
		if err != nil {
			return err
		}
		if duplicate {
			continue
		}
		if (p.isIdempotent || forceIdempotent) && msgs[i].ProducerID != "" && msgs[i].SeqNum > 0 {
			staged[msgs[i].ProducerID] = stagedProducerEntry{
				lastEpoch: msgs[i].Epoch,
				lastSeq:   msgs[i].SeqNum,
			}
		}

		if err := p.stampAppendTimeLocked(&msgs[i]); err != nil {
			return err
		}
		offset := nextOffset
		nextOffset++
		msgs[i].Offset = offset
		pending = append(pending, pendingLeaderMessage{
			index: i,
		})
		diskBatch = append(diskBatch, types.DiskMessage{
			Topic:       p.topic,
			Partition:   partitionID,
			Offset:      offset,
			ProducerID:  msgs[i].ProducerID,
			SeqNum:      msgs[i].SeqNum,
			Epoch:       msgs[i].Epoch,
			LeaderEpoch: msgs[i].LeaderEpoch, AppendTimeMS: msgs[i].AppendTimeMS,
			Payload:                      msgs[i].Payload,
			Key:                          msgs[i].Key,
			EventType:                    msgs[i].EventType,
			SchemaVersion:                msgs[i].SchemaVersion,
			AggregateVersion:             msgs[i].AggregateVersion,
			Metadata:                     msgs[i].Metadata,
			EventID:                      msgs[i].EventID,
			PayloadDigest:                msgs[i].PayloadDigest,
			TransactionalID:              msgs[i].TransactionalID,
			TransactionState:             msgs[i].TransactionState,
			TransactionMarker:            msgs[i].TransactionMarker,
			ControlBatchType:             msgs[i].ControlBatchType,
			ControlBatchVersion:          msgs[i].ControlBatchVersion,
			ControlBatchCoordinatorEpoch: msgs[i].ControlBatchCoordinatorEpoch,
			ControlBatchKey:              msgs[i].ControlBatchKey,
			ControlBatchValue:            msgs[i].ControlBatchValue,
		})
	}

	if len(diskBatch) == 0 {
		p.NotifyNewMessage()
		return nil
	}

	if err := writeBatchForAck(p.dh, diskBatch, p.flushSyncOnAck); err != nil {
		for _, msg := range pending {
			msgs[msg.index].Offset = 0
		}
		p.NotifyNewMessage()
		return fmt.Errorf("leader batch write failed: %w", err)
	}

	for _, msg := range pending {
		p.updateProducerStateWithMode(&msgs[msg.index], forceIdempotent, msgs[msg.index].Offset)
		p.indexTransactionMessage(msgs[msg.index])
	}
	p.LEO.Store(nextOffset)
	p.NotifyNewMessage()
	return nil
}

// AdvanceHWM sets HWM to the current LEO. Called after successful replication.
func (p *Partition) AdvanceHWM() {
	p.mu.Lock()
	defer p.mu.Unlock()
	wasAuthoritative := p.hwmAuthoritative
	p.hwmAuthoritative = true
	if !p.setHWMLocked(p.LEO.Load()) && !wasAuthoritative {
		p.signalHWMCheckpointLocked()
		p.NotifyNewMessage()
	}
}

// ReplicaAppend writes messages with pre-assigned offsets from the leader
// (follower replication). It preserves the leader's offset assignments and
// updates LEO; committed HWM advances separately.
func (p *Partition) ReplicaAppend(msgs []types.Message) error {
	return p.ReplicaAppendWithMode(msgs, false)
}

// ReplicaAppendWithMode preserves request-level producer sequencing on a
// follower so promotion does not forget idempotent records from a
// non-idempotent topic.
func (p *Partition) ReplicaAppendWithMode(msgs []types.Message, forceIdempotent bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.appendTimeSeeded = false
	if err := p.rollbackError(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}
	if p.id > math.MaxInt32 {
		return fmt.Errorf("partition ID %d exceeds int32 range", p.id)
	}

	partitionID := int32(p.id) // #nosec G115 -- p.id is validated before narrowing.
	initialLEO := p.LEO.Load()
	nextOffset := initialLEO
	pending := make([]int, 0, len(msgs))
	diskBatch := make([]types.DiskMessage, 0, len(msgs))
	stagedByOffset := make(map[uint64]types.Message)

	for i := range msgs {
		switch {
		case msgs[i].Offset < initialLEO:
			existing, err := p.dh.ReadMessages(msgs[i].Offset, 1)
			if err != nil {
				return fmt.Errorf("read replica offset %d: %w", msgs[i].Offset, err)
			}
			if len(existing) != 1 || !sameReplicatedMessage(existing[0], msgs[i]) {
				return fmt.Errorf("%w at offset %d", ErrReplicaOffsetConflict, msgs[i].Offset)
			}
			continue
		case msgs[i].Offset < nextOffset:
			existing, ok := stagedByOffset[msgs[i].Offset]
			if !ok || !sameReplicatedMessage(existing, msgs[i]) {
				// An inconsistent request batch is not evidence of a divergent
				// durable replica. Do not trigger replica quarantine for it.
				return fmt.Errorf("conflicting replica batch records at offset %d", msgs[i].Offset)
			}
			continue
		case msgs[i].Offset > nextOffset:
			return fmt.Errorf("%w: expected %d, got %d", ErrReplicaOffsetGap, nextOffset, msgs[i].Offset)
		}

		pending = append(pending, i)
		diskBatch = append(diskBatch, diskMessageFromMessage(p.topic, partitionID, msgs[i]))
		stagedByOffset[msgs[i].Offset] = msgs[i]
		nextOffset++
	}

	if err := writeBatchForAck(p.dh, diskBatch, p.flushSyncOnAck); err != nil {
		return fmt.Errorf("replica batch append failed: %w", err)
	}
	for _, i := range pending {
		p.updateProducerStateWithMode(&msgs[i], forceIdempotent || msgs[i].TransactionalID != "", msgs[i].Offset)
		p.indexTransactionMessage(msgs[i])
	}
	if len(pending) > 0 {
		p.LEO.Store(nextOffset)
		p.NotifyNewMessage()
	}
	return nil
}

// ReplicaAppendCompactedRange installs a leader-provided logical range while
// preserving holes created by compaction and advancing only LEO. HWM remains a
// separate authoritative transition.
func (p *Partition) ReplicaAppendCompactedRange(msgs []types.Message, endOffset uint64) error {
	return p.ReplicaAppendCompactedRangeWithHistory(msgs, endOffset, nil)
}

// ReplicaAppendCompactedRangeWithHistory also persists certified missing-record hashes.
func (p *Partition) ReplicaAppendCompactedRangeWithHistory(msgs []types.Message, endOffset uint64, gaps []disk.ConsumerHistoryGap) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.appendTimeSeeded = false
	if err := p.rollbackError(); err != nil {
		return err
	}
	if p.closed {
		return fmt.Errorf("partition %d is closed", p.id)
	}
	startOffset := p.LEO.Load()
	if endOffset <= startOffset {
		return fmt.Errorf("invalid compacted replica range [%d,%d)", startOffset, endOffset)
	}
	storage, ok := p.dh.(types.CompactedRangeStorage)
	if !ok {
		return fmt.Errorf("storage does not support compacted replica ranges")
	}
	if p.id > math.MaxInt32 {
		return fmt.Errorf("partition ID %d exceeds int32 range", p.id)
	}
	partitionID := int32(p.id) // #nosec G115 -- p.id is validated before narrowing.
	diskBatch := make([]types.DiskMessage, 0, len(msgs))
	previous := startOffset
	for i := range msgs {
		if msgs[i].Offset < startOffset || msgs[i].Offset >= endOffset || (i > 0 && msgs[i].Offset <= previous) {
			return fmt.Errorf("invalid compacted replica offset %d for range [%d,%d)", msgs[i].Offset, startOffset, endOffset)
		}
		previous = msgs[i].Offset
		diskBatch = append(diskBatch, diskMessageFromMessage(p.topic, partitionID, msgs[i]))
	}
	write := storage.WriteCompactedReplicaRange
	if len(gaps) != 0 {
		historyStorage, ok := storage.(interface {
			WriteCompactedReplicaRangeWithHistory(uint64, uint64, []types.DiskMessage, []disk.ConsumerHistoryGap) error
		})
		if !ok {
			return fmt.Errorf("storage does not support compacted replica history")
		}
		write = func(start, end uint64, records []types.DiskMessage) error {
			return historyStorage.WriteCompactedReplicaRangeWithHistory(start, end, records, gaps)
		}
	}
	if err := write(startOffset, endOffset, diskBatch); err != nil {
		return fmt.Errorf("compacted replica range append failed: %w", err)
	}
	for i := range msgs {
		p.updateProducerStateWithMode(&msgs[i], true, msgs[i].Offset)
		p.indexTransactionMessage(msgs[i])
	}
	p.LEO.Store(endOffset)
	p.NotifyNewMessage()
	return nil
}

func writeBatchDurably(storage types.StorageHandler, batch []types.DiskMessage) error {
	if len(batch) == 0 {
		return nil
	}
	if durable, ok := storage.(types.DurableBatchStorage); ok {
		return durable.WriteBatchSync(batch)
	}
	return storage.WriteBatch(batch)
}

func writeBatchForAck(storage types.StorageHandler, batch []types.DiskMessage, syncOnAck bool) error {
	if syncOnAck {
		return writeBatchDurably(storage, batch)
	}
	if len(batch) == 0 {
		return nil
	}
	return storage.WriteBatch(batch)
}

func diskMessageFromMessage(topic string, partition int32, msg types.Message) types.DiskMessage {
	return types.DiskMessage{
		Topic:       topic,
		Partition:   partition,
		Offset:      msg.Offset,
		ProducerID:  msg.ProducerID,
		SeqNum:      msg.SeqNum,
		Epoch:       msg.Epoch,
		LeaderEpoch: msg.LeaderEpoch, AppendTimeMS: msg.AppendTimeMS,
		Payload:                      msg.Payload,
		Key:                          msg.Key,
		EventType:                    msg.EventType,
		SchemaVersion:                msg.SchemaVersion,
		AggregateVersion:             msg.AggregateVersion,
		Metadata:                     msg.Metadata,
		EventID:                      msg.EventID,
		PayloadDigest:                msg.PayloadDigest,
		TransactionalID:              msg.TransactionalID,
		TransactionState:             msg.TransactionState,
		TransactionMarker:            msg.TransactionMarker,
		ControlBatchType:             msg.ControlBatchType,
		ControlBatchVersion:          msg.ControlBatchVersion,
		ControlBatchCoordinatorEpoch: msg.ControlBatchCoordinatorEpoch,
		ControlBatchKey:              msg.ControlBatchKey,
		ControlBatchValue:            msg.ControlBatchValue,
	}
}

func sameReplicatedMessage(a, b types.Message) bool {
	return a.AppendTimeMS == b.AppendTimeMS && a.Offset == b.Offset && a.ProducerID == b.ProducerID && a.SeqNum == b.SeqNum && a.LeaderEpoch == b.LeaderEpoch &&
		a.Payload == b.Payload && a.Key == b.Key && a.Epoch == b.Epoch &&
		a.EventType == b.EventType && a.SchemaVersion == b.SchemaVersion &&
		a.AggregateVersion == b.AggregateVersion && a.Metadata == b.Metadata &&
		a.EventID == b.EventID && a.PayloadDigest == b.PayloadDigest &&
		a.TransactionalID == b.TransactionalID && a.TransactionState == b.TransactionState &&
		a.TransactionMarker == b.TransactionMarker && a.ControlBatchType == b.ControlBatchType &&
		a.ControlBatchVersion == b.ControlBatchVersion &&
		a.ControlBatchCoordinatorEpoch == b.ControlBatchCoordinatorEpoch &&
		bytes.Equal(a.ControlBatchKey, b.ControlBatchKey) && bytes.Equal(a.ControlBatchValue, b.ControlBatchValue)
}
func (p *Partition) NotifyNewMessage() {
	p.messageNotifyMu.Lock()
	previous := p.messageNotifyCh
	p.messageGeneration++
	p.messageNotifyCh = make(chan struct{})
	close(previous)
	p.messageNotifyMu.Unlock()
}

// MessageNotification returns a monotonic generation and a channel closed by
// the next append/commit event. Every waiter on the same generation wakes.
func (p *Partition) MessageNotification() (uint64, <-chan struct{}) {
	p.messageNotifyMu.Lock()
	defer p.messageNotifyMu.Unlock()
	return p.messageGeneration, p.messageNotifyCh
}

func (p *Partition) readMessages(offset uint64, max int) ([]types.Message, error) {
	return p.dh.ReadMessages(offset, max)
}

// ReadMessagesBounded keeps production disk reads within the caller's decoded
// byte budget. Alternate in-memory storage retains compatibility and reports a
// conservative estimate for the records it returns.
func (p *Partition) readMessagesBounded(offset uint64, maxRecords, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	if reader, ok := p.dh.(types.BoundedStorageReader); ok {
		return reader.ReadMessagesBounded(offset, maxRecords, maxBytes, allowOversizedFirst)
	}
	messages, err := p.dh.ReadMessages(offset, maxRecords)
	if err != nil {
		return nil, 0, err
	}
	return fitMessagesToDecodedBudget(messages, maxBytes, allowOversizedFirst)
}

func (p *Partition) readMessagesForMaintenance(offset uint64, maxRecords, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	if reader, ok := p.dh.(interface {
		ReadMessagesForMaintenance(uint64, int, int, bool) ([]types.Message, int, error)
	}); ok {
		return reader.ReadMessagesForMaintenance(offset, maxRecords, maxBytes, allowOversizedFirst)
	}
	return p.readMessagesBounded(offset, maxRecords, maxBytes, allowOversizedFirst)
}

func fitMessagesToDecodedBudget(messages []types.Message, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	if maxBytes <= 0 {
		return messages, estimateDecodedMessageBytes(messages), nil
	}
	used := 0
	for index, message := range messages {
		size := estimateDecodedMessageBytes([]types.Message{message})
		if used+size > maxBytes && (!allowOversizedFirst || index > 0) {
			return messages[:index], used, nil
		}
		used += size
	}
	return messages, used, nil
}

func estimateDecodedMessageBytes(messages []types.Message) int {
	total := 0
	for _, message := range messages {
		total += 128 + len(message.Topic) + len(message.ProducerID) + len(message.Payload) + len(message.Key) +
			len(message.EventType) + len(message.Metadata) + len(message.EventID) + len(message.PayloadDigest) +
			len(message.TransactionalID) + len(message.TransactionState) + len(message.TransactionMarker) +
			len(message.ControlBatchType) + len(message.ControlBatchKey) + len(message.ControlBatchValue)
	}
	return total
}

// FirstOffset returns the current retention boundary for read-only clients.
func (p *Partition) firstOffset() uint64 {
	return p.dh.GetFirstOffset()
}

// LastStableOffset returns the first offset that may still be blocked by an
// unresolved transaction, capped by the committed and flushed partition tail.
// CheckedLastStableOffset distinguishes an empty committed log from a fenced
// partition. Derived indexes must never interpret an unavailable boundary as 0.
func (p *Partition) CheckedLastStableOffset() (uint64, error) {
	return p.lastStableOffset(true)
}

func (p *Partition) lastStableOffset(checkSnapshot bool) (uint64, error) {
	if err := p.RecoveryError(); err != nil {
		return 0, err
	}
	p.mu.RLock()
	if checkSnapshot && p.snapshotRecovery {
		p.mu.RUnlock()
		return 0, fmt.Errorf("snapshot recovery is pending")
	}
	if err := p.hwmReadinessErrorLocked(); err != nil {
		p.mu.RUnlock()
		return 0, err
	}
	hwm := p.HWM
	p.mu.RUnlock()

	flushed := p.dh.GetFlushedOffset()
	if flushed < hwm {
		hwm = flushed
	}
	p.pruneTransactionIndex(p.dh.GetFirstOffset())
	p.txnMarkerMu.Lock()
	defer p.txnMarkerMu.Unlock()
	return firstUnresolvedOpenOffset(hwm, p.txnRetentionFloor, p.txnOpenOffsets, p.txnMarkers, p.txnResolver), nil
}
func (p *Partition) ReadCommitted(offset uint64, max int) ([]types.Message, error) {
	messages, _, err := p.ReadCommittedBounded(offset, max, 0, true)
	return messages, err
}

// ReadCommittedBounded applies transaction visibility while bounding storage
// bytes decoded during the scan.
func (p *Partition) ReadCommittedBounded(offset uint64, max, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	messages, decodedBytes, _, err := p.ReadCommittedPage(offset, max, maxBytes, allowOversizedFirst)
	return messages, decodedBytes, err
}

// ReadCommittedPage returns the next scanned offset even when every decoded
// record was filtered out. Callers retain it separately from delivered offsets.
func (p *Partition) readCommittedPage(offset uint64, max, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, uint64, error) {
	if err := p.RecoveryError(); err != nil {
		return nil, 0, offset, fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessError(); err != nil {
		return nil, 0, offset, err
	}
	p.mu.RLock()
	hwm := p.HWM
	p.mu.RUnlock()

	// Cap at flushed offset to avoid reading data not yet on disk.
	flushed := p.dh.GetFlushedOffset()
	if flushed < hwm {
		hwm = flushed
	}

	earliest := p.dh.GetFirstOffset()
	if offset < earliest {
		return nil, 0, offset, &types.OffsetOutOfRangeError{
			Requested: offset,
			Earliest:  earliest,
			Latest:    hwm,
		}
	}

	if offset >= hwm {
		return nil, 0, offset, nil
	}
	p.pruneTransactionIndex(earliest)

	canRead := hwm - offset
	if canRead <= math.MaxInt && max > int(canRead) { // #nosec G115 -- canRead is bounded by math.MaxInt before narrowing.
		max = int(canRead) // #nosec G115 -- canRead is bounded by math.MaxInt before narrowing.
	}

	return p.readVisibleCommittedBounded(offset, max, maxBytes, allowOversizedFirst, hwm, hwm)
}

// ReadCommittedRange is the non-consuming counterpart to ReadCommitted for a
// fixed, exclusive upper bound.  It applies the same transaction visibility
// rules while ensuring callers cannot accidentally read records appended after
// a page's captured end offset.
func (p *Partition) readCommittedRange(offset, endOffset uint64, max int) ([]types.Message, error) {
	if err := p.RecoveryError(); err != nil {
		return nil, fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if err := p.hwmReadinessError(); err != nil {
		return nil, err
	}
	p.mu.RLock()
	hwm := p.HWM
	p.mu.RUnlock()

	flushed := p.dh.GetFlushedOffset()
	if flushed < hwm {
		hwm = flushed
	}
	readEnd := min(endOffset, hwm)
	earliest := p.dh.GetFirstOffset()
	if offset < earliest {
		return nil, &types.OffsetOutOfRangeError{Requested: offset, Earliest: earliest, Latest: readEnd}
	}
	if offset >= readEnd {
		return nil, nil
	}
	p.pruneTransactionIndex(earliest)
	if remaining := readEnd - offset; remaining <= math.MaxInt && max > int(remaining) { // #nosec G115 -- checked before narrowing.
		max = int(remaining) // #nosec G115 -- checked before narrowing.
	}
	// The page bound limits returned records, not the commit decision. A
	// transaction's durable marker may lie beyond this page's end offset.
	return p.readVisibleCommitted(offset, max, hwm, readEnd)
}

func (p *Partition) readVisibleCommitted(offset uint64, max int, hwm, readEnd uint64) ([]types.Message, error) {
	messages, _, _, err := p.readVisibleCommittedBounded(offset, max, 0, true, hwm, readEnd)
	return messages, err
}

func (p *Partition) readVisibleCommittedBounded(offset uint64, max, maxBytes int, allowOversizedFirst bool, hwm, readEnd uint64) ([]types.Message, int, uint64, error) {
	if max <= 0 {
		return nil, 0, offset, nil
	}

	p.txnMarkerMu.Lock()
	defer p.txnMarkerMu.Unlock()
	resolver := p.txnResolver
	lso := firstUnresolvedOpenOffset(hwm, p.txnRetentionFloor, p.txnOpenOffsets, p.txnMarkers, resolver)
	scanLimit := min(readEnd, hwm)
	if lso < scanLimit {
		scanLimit = lso
	}
	messages, decodedBytes, _, _, next, err := p.readCommittedScanRangeBounded(offset, scanLimit, hwm, max, maxBytes, 0, allowOversizedFirst, p.txnMarkers, resolver)
	return messages, decodedBytes, next, err
}

func (p *Partition) readCommittedScanRangeBounded(offset, scanLimit, committedHWM uint64, maxVisible, maxBytes, maxScanned int, allowOversizedFirst bool, markers map[transactionMarkerKey]transactionMarkerInfo, resolver TransactionDecisionResolver) ([]types.Message, int, int, int, uint64, error) {
	return p.readCommittedScanRangeUsing(offset, scanLimit, committedHWM, maxVisible, maxBytes, maxScanned, allowOversizedFirst, markers, resolver, p.readMessagesBounded)
}

func (p *Partition) readCommittedScanRangeUsing(offset, scanLimit, committedHWM uint64, maxVisible, maxBytes, maxScanned int, allowOversizedFirst bool, markers map[transactionMarkerKey]transactionMarkerInfo, resolver TransactionDecisionResolver, read func(uint64, int, int, bool) ([]types.Message, int, error)) ([]types.Message, int, int, int, uint64, error) {
	if offset >= scanLimit {
		return nil, 0, 0, 0, offset, nil
	}

	capacity := maxVisible
	if capacity > 1024 {
		capacity = 1024
	}
	visible := make([]types.Message, 0, capacity)
	decodedBytes := 0
	scannedRecords, scannedPayloadBytes := 0, 0
	current := offset
	// Start with the caller's visible demand: eagerly decoding 1024 records for
	// an eight-record fetch discards most of the work and repeats it next time.
	// Grow only across fully filtered pages so long aborted/control runs still
	// scan efficiently. The byte budget and visibility boundary remain fixed.
	scanBatchSize := min(1024, maxVisible)
	for current < scanLimit && len(visible) < maxVisible {
		remaining := scanLimit - current
		readMax := scanBatchSize
		if maxScanned > 0 {
			readMax = min(readMax, maxScanned-scannedRecords)
		}
		if remaining <= math.MaxInt && readMax > int(remaining) { // #nosec G115 -- remaining is bounded by math.MaxInt before narrowing.
			readMax = int(remaining) // #nosec G115 -- remaining is bounded by math.MaxInt before narrowing.
		}
		if readMax <= 0 {
			break
		}

		remainingBytes := 0
		if maxBytes > 0 {
			remainingBytes = maxBytes - decodedBytes
			if remainingBytes <= 0 && decodedBytes > 0 {
				break
			}
		}
		batch, batchBytes, err := read(current, readMax, remainingBytes, allowOversizedFirst && decodedBytes == 0)
		if err != nil {
			return nil, decodedBytes, scannedRecords, scannedPayloadBytes, offset, err
		}
		decodedBytes += batchBytes
		scannedRecords += len(batch)
		for _, msg := range batch {
			scannedPayloadBytes += len(msg.Key) + len(msg.Payload)
		}
		if len(batch) == 0 {
			break
		}
		visibleBefore := len(visible)
		for _, msg := range batch {
			if msg.Offset >= scanLimit {
				// Compacted reads can return the first surviving record beyond
				// this fixed boundary. A full batch must not retry that hole.
				return visible, decodedBytes, scannedRecords, scannedPayloadBytes, scanLimit, nil
			}
			next := msg.Offset + 1
			if next <= current {
				next = current + 1
			}
			current = next
			if isReadCommittedVisible(msg, committedHWM, markers, resolver) {
				visible = append(visible, msg)
				if len(visible) == maxVisible {
					break
				}
			}
		}
		if len(batch) < readMax {
			break
		}
		if maxBytes > 0 && decodedBytes >= maxBytes {
			break
		}
		if len(visible) == visibleBefore {
			scanBatchSize = min(1024, scanBatchSize*2)
		} else {
			scanBatchSize = min(1024, maxVisible-len(visible))
		}
	}
	return visible, decodedBytes, scannedRecords, scannedPayloadBytes, current, nil
}

func (p *Partition) indexTransactionMessage(msg types.Message) {
	if msg.TransactionalID == "" {
		return
	}
	key := messageTransactionMarkerKey(msg)
	p.txnMarkerMu.Lock()
	defer p.txnMarkerMu.Unlock()
	beforeMarker, hadMarker := p.txnMarkers[key]
	beforeOpen, hadOpen := p.txnOpenOffsets[key]
	defer func() {
		marker, hasMarker := p.txnMarkers[key]
		open, hasOpen := p.txnOpenOffsets[key]
		if beforeMarker != marker || hadMarker != hasMarker || beforeOpen != open || hadOpen != hasOpen {
			p.advanceTransactionEvidenceRevisionLocked()
		}
	}()
	if p.txnMarkers == nil {
		p.txnMarkers = make(map[transactionMarkerKey]transactionMarkerInfo)
	}
	if p.txnOpenOffsets == nil {
		p.txnOpenOffsets = make(map[transactionMarkerKey]uint64)
	}
	if msg.TransactionMarker != types.TransactionMarkerNone {
		if existing, ok := p.txnMarkers[key]; !ok || msg.Offset >= existing.offset {
			marker := transactionMarkerInfo{marker: msg.TransactionMarker, offset: msg.Offset, coordinatorEpoch: msg.ControlBatchCoordinatorEpoch}
			if openOffset, open := p.txnOpenOffsets[key]; open && msg.Offset > openOffset {
				marker.openOffset = openOffset
				marker.hasOpenOffset = true
				if transactionDecisionMatchesMarker(key, marker, p.txnResolver) {
					delete(p.txnOpenOffsets, key)
				}
			}
			p.txnMarkers[key] = marker
		}
		return
	}
	if msg.TransactionState == types.TransactionStateOpen {
		if marker, ok := p.txnMarkers[key]; ok && marker.offset > msg.Offset {
			marker.openOffset = msg.Offset
			marker.hasOpenOffset = true
			p.txnMarkers[key] = marker
			if transactionDecisionMatchesMarker(key, marker, p.txnResolver) {
				delete(p.txnOpenOffsets, key)
				return
			}
		}
		marker, hasMarker := p.txnMarkers[key]
		existing, open := p.txnOpenOffsets[key]
		startsAfterMarker := hasMarker && existing < marker.offset && msg.Offset > marker.offset
		if !open || msg.Offset < existing || startsAfterMarker {
			p.txnOpenOffsets[key] = msg.Offset
		}
	}
}

func (p *Partition) pruneTransactionIndex(retentionFloor uint64) {
	p.txnMarkerMu.Lock()
	defer p.txnMarkerMu.Unlock()
	if retentionFloor <= p.txnRetentionFloor {
		return
	}
	for key, marker := range p.txnMarkers {
		if marker.offset >= retentionFloor {
			continue
		}
		delete(p.txnMarkers, key)
		delete(p.txnOpenOffsets, key)
	}
	p.txnRetentionFloor = retentionFloor
	p.advanceTransactionEvidenceRevisionLocked()
}

// This revision covers authoritative visibility evidence even when appends do
// not take the snapshot cut's gates. Saturation permanently disables transaction
// certification; ordinary reads and nontransactional raw certification continue.
func (p *Partition) advanceTransactionEvidenceRevisionLocked() {
	if p.txnEvidenceRevision != math.MaxUint64 {
		p.txnEvidenceRevision++
	}
}

func (p *Partition) rebuildTransactionMarkerIndex() error {
	state, err := p.scanRawRecoveryState()
	if err != nil {
		return err
	}
	p.installTransactionState(state)
	return nil
}

type transactionMarkerKey struct {
	transactionalID string
	epoch           int64
}

type transactionMarkerInfo struct {
	marker           string
	offset           uint64
	coordinatorEpoch int64
	openOffset       uint64
	hasOpenOffset    bool
}

func messageTransactionMarkerKey(msg types.Message) transactionMarkerKey {
	return transactionMarkerKey{transactionalID: msg.TransactionalID, epoch: msg.Epoch}
}

func firstUnresolvedOpenOffset(hwm, retentionFloor uint64, openOffsets map[transactionMarkerKey]uint64, markers map[transactionMarkerKey]transactionMarkerInfo, resolver TransactionDecisionResolver) uint64 {
	firstUnresolved := hwm
	for key, marker := range markers {
		if marker.hasOpenOffset && (marker.offset >= hwm || !transactionDecisionMatchesMarker(key, marker, resolver)) {
			firstUnresolved = min(firstUnresolved, max(marker.openOffset, retentionFloor))
		}
	}
	for key, offset := range openOffsets {
		if offset >= hwm {
			continue
		}
		marker, ok := markers[key]
		if ok && marker.offset < hwm && marker.offset > offset && transactionDecisionMatchesMarker(key, marker, resolver) {
			// This is a derived-cache deletion, not a loss of authoritative
			// evidence: marker.hasOpenOffset retains the open for scratch cuts.
			// Marker replacement, pruning and state installation are revisioned.
			delete(openOffsets, key)
			continue
		}
		if offset < retentionFloor {
			offset = retentionFloor
		}
		if offset < firstUnresolved {
			firstUnresolved = offset
		}
	}
	return firstUnresolved
}

func transactionDecisionMatchesMarker(key transactionMarkerKey, marker transactionMarkerInfo, resolver TransactionDecisionResolver) bool {
	if resolver == nil {
		return true
	}
	if epochResolver, ok := resolver.(transactionCoordinatorEpochResolver); ok {
		state, coordinatorEpoch, known := epochResolver.TransactionDecisionWithCoordinatorEpoch(key.transactionalID, key.epoch)
		if !known {
			return true
		}
		epochMatches := coordinatorEpoch == 0 || marker.coordinatorEpoch == coordinatorEpoch
		return epochMatches && (marker.marker == types.TransactionMarkerCommit && state == types.TransactionStateCommitted ||
			marker.marker == types.TransactionMarkerAbort && state == types.TransactionStateAborted)
	}
	state, known := resolver.TransactionDecision(key.transactionalID, key.epoch)
	if !known {
		return true
	}
	return marker.marker == types.TransactionMarkerCommit && state == types.TransactionStateCommitted ||
		marker.marker == types.TransactionMarkerAbort && state == types.TransactionStateAborted
}

func isReadCommittedVisible(msg types.Message, hwm uint64, markers map[transactionMarkerKey]transactionMarkerInfo, resolver TransactionDecisionResolver) bool {
	marker, ok := markers[messageTransactionMarkerKey(msg)]
	return isReadCommittedVisibleWithMarker(msg, hwm, marker, ok, resolver)
}

func isReadCommittedVisibleWithMarker(msg types.Message, hwm uint64, marker transactionMarkerInfo, ok bool, resolver TransactionDecisionResolver) bool {
	if msg.TransactionMarker != types.TransactionMarkerNone {
		return false
	}
	if msg.TransactionalID == "" {
		return true
	}
	if msg.TransactionState == types.TransactionStateAborted {
		return false
	}
	key := messageTransactionMarkerKey(msg)
	return ok && marker.offset < hwm && marker.offset > msg.Offset && marker.marker == types.TransactionMarkerCommit &&
		transactionDecisionMatchesMarker(key, marker, resolver)
}

func (p *Partition) RecoverProducerStateFromLog() error {
	if p.dh == nil || p.producerStateCh == nil {
		return nil
	}
	if p.BootstrapPending() {
		return nil
	}
	return p.recoverProducerStateFromLog()
}

func (p *Partition) recoverProducerStateFromLog() error {
	state, err := p.scanRawRecoveryState()
	if err != nil {
		return err
	}
	p.installProducerState(state)
	p.signalProducerStateCheckpoint()
	return nil
}

func producerStateAfter(candidate, current producerStateCheckpointEntry) bool {
	return candidate.Epoch > current.Epoch ||
		candidate.Epoch == current.Epoch && candidate.Seq > current.Seq ||
		candidate.Epoch == current.Epoch && candidate.Seq == current.Seq && candidate.Offset > current.Offset
}

// ProducerSequenceOffset returns the durable offset assigned to one
// producer/epoch/sequence tuple. The idempotent producer-state cache retains
// only the latest sequence, so duplicate acknowledgement and replication
// recovery use the log as the authoritative lookup source.
func (p *Partition) producerSequenceOffset(producerID string, epoch int64, sequence uint64) (uint64, bool, error) {
	if err := p.RecoveryError(); err != nil {
		return 0, false, fmt.Errorf("partition recovery incomplete: %w", err)
	}
	if producerID == "" || sequence == 0 {
		return 0, false, fmt.Errorf("producer ID and positive sequence are required")
	}
	p.mu.RLock()
	closed, handler := p.closed, p.dh
	p.mu.RUnlock()
	if closed || handler == nil {
		return 0, false, fmt.Errorf("partition is closed")
	}

	offset, tail := handler.GetFirstOffset(), handler.GetAbsoluteOffset()
	for offset < tail {
		messages, err := p.readMessages(offset, 1024)
		if err != nil {
			return 0, false, err
		}
		if len(messages) == 0 {
			break
		}
		for _, message := range messages {
			if message.ProducerID == producerID && message.Epoch == epoch && message.SeqNum == sequence {
				return message.Offset, true, nil
			}
		}
		next := messages[len(messages)-1].Offset + 1
		if next <= offset {
			return 0, false, fmt.Errorf("producer sequence scan did not advance from offset %d", offset)
		}
		offset = next
	}
	return 0, false, nil
}

func (p *Partition) StartProducerStateMaintenance() {
	if p.producerStateCh == nil {
		return
	}
	p.producerMaintenanceOnce.Do(func() {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return
		}
		p.producerStateWG.Add(2)
		p.mu.Unlock()
		go p.runProducerStateCheckpointLoop()
		go p.runProducerCleanup()
	})
}

// FlushDisk forces all pending async writes to disk.
// The data barrier is unconditional: unchanged metadata cannot prove that no
// data is pending. Only checkpoint publication is conditional on saved state.
func (p *Partition) FlushDisk() {
	if p.BootstrapPending() {
		return
	}
	p.dh.Flush()
	p.persistFlushCheckpoints()
}

// FlushCommittedData performs the FSM's data flush and checkpoint publication.
// Disk storage can reuse a completed synchronous append for the data flush.
func (p *Partition) FlushCommittedData(hwm uint64) {
	if p.BootstrapPending() {
		return
	}
	if storage, ok := p.dh.(interface{ FlushCommittedData(uint64) }); ok {
		storage.FlushCommittedData(hwm)
	} else {
		p.dh.Flush()
	}
	p.persistFlushCheckpoints()
}

func (p *Partition) persistFlushCheckpoints() {
	if err := p.persistHWMCheckpoint(); err != nil {
		p.warnHWMCheckpoint(err)
		p.signalHWMCheckpointLocked()
	}
	if err := p.persistProducerStateCheckpoint(); err != nil {
		util.Warn("failed to persist producer state checkpoint %s during flush: %v", p.producerStatePath, err)
		p.signalProducerStateCheckpoint()
	}
}

// FlushOnAck crosses the filesystem sync boundary only when the configured
// cluster acknowledgement contract requires it. Explicit recovery, segment,
// shutdown, and maintenance flushes continue to use FlushDisk directly.
func (p *Partition) FlushOnAck() {
	if !p.flushSyncOnAck {
		return
	}
	// The data barrier still drains queued writes. Storage can reuse a
	// successful sync only if it covers the complete current file and cut.
	p.FlushCommittedData(p.GetHWM())
}

func (p *Partition) GetFirstOffset() uint64 {
	if p.dh == nil {
		return 0
	}
	return p.dh.GetFirstOffset()
}
func (p *Partition) GetLatestOffset() uint64 {
	if p.dh == nil {
		return 0
	}
	return p.dh.GetLatestOffset()
}

func (p *Partition) offsetRange(hwm uint64) PartitionOffsetRange {
	if p.dh == nil {
		return PartitionOffsetRange{}
	}

	latest := hwm
	flushed := p.dh.GetFlushedOffset()
	if flushed < latest {
		latest = flushed
	}

	return PartitionOffsetRange{
		Earliest: p.dh.GetFirstOffset(),
		Latest:   latest,
		LEO:      p.LEO.Load(),
		HWM:      hwm,
	}
}
func (p *Partition) ID() int {
	return p.id
}

// NextOffset returns the next available offset in the partition (Log End Offset).
func (p *Partition) NextOffset() uint64 {
	return p.LEO.Load()
}

// BeginReplicationMutation prevents a stale materialization reconcile from
// truncating a locally appended record before its replication decision has
// applied the corresponding committed HWM.
func (p *Partition) BeginReplicationMutation() func() {
	p.reconcileMu.RLock()
	return p.reconcileMu.RUnlock
}

func (p *Partition) ReserveOffsets(count int) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.RecoveryError(); err != nil {
		return p.LEO.Load(), err
	}
	if p.closed {
		return p.LEO.Load(), fmt.Errorf("partition is closed")
	}
	if count <= 0 {
		return p.LEO.Load(), nil
	}
	delta := uint64(count) // #nosec G115 -- count is positive before widening.
	for {
		current := p.LEO.Load()
		if delta > math.MaxUint64-current {
			return current, fmt.Errorf("offset reservation overflow: current=%d count=%d", current, count)
		}
		if p.LEO.CompareAndSwap(current, current+delta) {
			return current, nil
		}
	}
}

// ApplyReplicaHWM advances the local committed watermark only when the data is present.
func (p *Partition) ApplyReplicaHWM(hwm uint64) error {
	if p.BootstrapPending() {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.rollbackError(); err != nil {
		return err
	}
	// Pending may have changed while this operation waited for exclusion.
	if p.BootstrapPending() {
		return nil
	}
	if hwm > p.LEO.Load() {
		return fmt.Errorf("commit watermark %d is ahead of local LEO %d", hwm, p.LEO.Load())
	}
	wasAuthoritative := p.hwmAuthoritative
	p.hwmAuthoritative = true
	if p.setHWMLocked(hwm) {
		p.NotifyNewMessage()
	} else if !wasAuthoritative {
		p.signalHWMCheckpointLocked()
		p.NotifyNewMessage()
	}
	return nil
}

// MarkReplicaCatchupVerified records the exact cluster boundary whose prefix
// was checked against an in-sync replica. The tuple prevents a stale check
// from admitting the replica after a leader, topic, or HWM change.
func (p *Partition) MarkReplicaCatchupVerified(leaderEpoch int, lifecycleEpoch, hwm uint64) {
	// Compatibility only: a metadata tuple cannot certify local log contents.
}

func (p *Partition) ReplicaCatchupVerified(leaderEpoch int, lifecycleEpoch, hwm uint64) bool {
	return p.ValidateReplicaCatchupEligibility(leaderEpoch, lifecycleEpoch, hwm, 0) == nil
}

// ReconcileCommittedHWM prepares a replica for leadership using the durable cluster watermark.
// Any local tail beyond that watermark was never committed and must not survive leader promotion.
func (p *Partition) ReconcileCommittedHWM(hwm uint64) error {
	return p.repairReplicaTail(context.Background(), hwm, 0, nil, hwm, nil, false, committedReplicaReconcile, nil, nil)
}

// ReconcilePendingPartitionCommit applies an authoritative HWM only while the
// typed marker validated by the caller still owns the reconciliation fence.
func (p *Partition) ReconcilePendingPartitionCommit(pending PendingPartitionCommit, hwm uint64) error {
	if pending.marker == nil {
		return fmt.Errorf("uncertain partition commit marker is unavailable")
	}
	return p.repairReplicaTail(context.Background(), hwm, 0, nil, hwm, nil, false, committedReplicaReconcile, pending.marker, nil)
}

// TruncateReplicaTail removes only records above a repair boundary. It does not
// publish that boundary as committed; prefix verification must complete first.
func (p *Partition) TruncateReplicaTail(offset uint64) error {
	return p.TruncateReplicaTailContext(context.Background(), offset)
}

// TruncateReplicaTailContext cancels queued repair before it changes storage.
func (p *Partition) TruncateReplicaTailContext(ctx context.Context, offset uint64) error {
	return p.repairReplicaTail(ctx, offset, 0, nil, 0, nil, false, speculativeReplicaTail, nil, nil)
}

// ApplyReplicaRollback moves a recovering follower to a leader-proven
// divergence boundary. Callers must validate the source replica, leader and
// lifecycle epochs, and authoritative committed HWM before invoking it. The
// public replica-tail helper deliberately cannot cross the local committed
// HWM; this internal recovery transition may move that stale local watermark
// backward so the follower can refetch the authoritative prefix.
func (p *Partition) ApplyReplicaRollback(offset uint64) error {
	return p.applyReplicaRollback(context.Background(), offset, p.NextOffset(), nil, offset, nil, false)
}

// ReconcileSnapshotHWM stages the snapshot visibility boundary without
// deleting any later local records. Raft replays its committed log tail after
// Restore returns, then FinalizeSnapshotRecovery publishes the replayed HWM.
func (p *Partition) ReconcileSnapshotHWM(snapshotHWM uint64) error {
	if p.BootstrapPending() {
		return nil
	}
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	// Pending may have changed while this operation waited for exclusion.
	if p.BootstrapPending() {
		return nil
	}
	p.eventIDGeneration.Add(1)
	if p.snapshotRecovery {
		if snapshotHWM < p.recoverySnapshotHWM {
			return fmt.Errorf("snapshot recovery boundary changed: current=%d requested=%d", p.recoverySnapshotHWM, snapshotHWM)
		}
		// Raft can install a newer snapshot while this node is still
		// recovering. Advance the staged boundary without discarding a
		// locally retained tail or a later commit already applied here.
		p.recoverySnapshotHWM = snapshotHWM
		if visible := min(snapshotHWM, p.LEO.Load()); visible > p.HWM {
			p.HWM = visible
		}
		return nil
	}
	leo := p.LEO.Load()
	p.recoveryCheckpointHWM = p.HWM
	p.recoverySnapshotHWM = snapshotHWM
	p.HWM = min(snapshotHWM, leo)
	p.hwmAuthoritative = true
	p.snapshotRecovery = true
	return nil
}

// FinalizeSnapshotRecovery publishes the applied FSM watermark after snapshot
// replay. A later Raft commit can still be in flight, so keep any local tail
// hidden above that watermark until leadership or replica catch-up reconciles it.
func (p *Partition) FinalizeSnapshotRecovery(hwm uint64) error {
	if p.BootstrapPending() {
		return nil
	}
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()
	p.mu.Lock()
	defer p.mu.Unlock()
	// Pending may have changed while this operation waited for exclusion.
	if p.BootstrapPending() {
		return nil
	}
	if !p.snapshotRecovery {
		if hwm < p.HWM {
			return fmt.Errorf("committed HWM regression: current=%d requested=%d", p.HWM, hwm)
		}
		if hwm <= p.LEO.Load() {
			p.HWM = hwm
		}
		p.hwmAuthoritative = true
		p.signalHWMCheckpointLocked()
		return nil
	}
	checkpointHWM := p.recoveryCheckpointHWM
	if hwm < checkpointHWM {
		return fmt.Errorf("committed HWM regression: current=%d requested=%d", checkpointHWM, hwm)
	}
	if hwm < p.HWM {
		return fmt.Errorf("committed HWM regression: current=%d requested=%d", p.HWM, hwm)
	}
	p.snapshotRecovery = false
	p.recoveryCheckpointHWM = 0
	p.recoverySnapshotHWM = 0
	if p.LEO.Load() < hwm {
		if p.HWM > p.LEO.Load() {
			p.HWM = p.LEO.Load()
		}
		p.signalHWMCheckpointLocked()
		return nil
	}
	p.HWM = hwm
	p.hwmAuthoritative = true
	// A save may have been deferred during replay, including a retry of a
	// pre-snapshot failure. Equality at publication will suppress redundant I/O.
	p.signalHWMCheckpointLocked()
	return nil
}

func (p *Partition) SnapshotRecoveryPending() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.snapshotRecovery
}

// RecoveryCommittedHWMFloor returns the lowest authoritative watermark that
// can safely finish recovery without hiding data that was already committed
// in the local durable checkpoint.
func (p *Partition) RecoveryCommittedHWMFloor() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.snapshotRecovery && p.recoveryCheckpointHWM > p.HWM {
		return p.recoveryCheckpointHWM
	}
	return p.HWM
}

func (p *Partition) SetHWM(hwm uint64) {
	if p.BootstrapPending() {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rollbackError() != nil {
		return
	}
	// Pending may have changed while this operation waited for exclusion.
	if p.BootstrapPending() {
		return
	}
	wasAuthoritative := p.hwmAuthoritative
	p.hwmAuthoritative = true
	if p.setHWMLocked(hwm) {
		p.NotifyNewMessage()
	} else if !wasAuthoritative {
		p.signalHWMCheckpointLocked()
		p.NotifyNewMessage()
	}
}

func (p *Partition) setHWMLocked(hwm uint64) bool {
	if p.BootstrapPending() {
		return false
	}
	if hwm <= p.HWM {
		return false
	}
	p.HWM = hwm
	if !p.snapshotRecovery {
		p.signalHWMCheckpointLocked()
	}
	return true
}

func (p *Partition) signalHWMCheckpointLocked() {
	if p.hwmCheckpointCh == nil {
		return
	}
	select {
	case p.hwmCheckpointCh <- struct{}{}:
	default:
	}
}

func (p *Partition) runHWMCheckpointLoop() {
	defer p.hwmCheckpointWG.Done()

	ticker := time.NewTicker(hwmCheckpointInterval)
	defer ticker.Stop()

	dirty := false
	for {
		select {
		case <-p.hwmCheckpointCh:
			dirty = true
		case <-ticker.C:
			if dirty {
				if err := p.persistHWMCheckpoint(); err != nil {
					p.warnHWMCheckpoint(err)
				} else {
					dirty = false
				}
			}
		case <-p.closeCh:
			if err := p.persistHWMCheckpoint(); err != nil {
				util.Warn("failed to persist HWM checkpoint %s during shutdown: %v", p.hwmCheckpointPath, err)
			}
			return
		}
	}
}

// Serialize capture and publication; concurrent changes remain different
// from the last successfully saved image and are retried by the checkpoint loop.
func (p *Partition) persistHWMCheckpoint() error {
	p.hwmCheckpointMu.Lock()
	defer p.hwmCheckpointMu.Unlock()
	if p.BootstrapPending() {
		return nil
	}
	p.mu.RLock()
	hwm, authoritative, recovering := p.HWM, p.hwmAuthoritative, p.snapshotRecovery
	p.mu.RUnlock()
	if p.hwmCheckpointPath == "" || !authoritative || recovering {
		return nil
	}
	return p.persistHWMCheckpointLocked(hwm, false)
}

// Caller owns hwmCheckpointMu, including bootstrap and rollback publication.
func (p *Partition) persistHWMCheckpointLocked(hwm uint64, strict bool) error {
	checkpoint := hwmCheckpoint{Version: hwmCheckpointVersion, HWM: hwm}
	if p.hwmCheckpointSaved != nil && *p.hwmCheckpointSaved == checkpoint && (!strict || p.hwmCheckpointStrict) {
		return nil
	}
	// Replacement may succeed before directory sync fails. Even a return to
	// the previous value must retry the complete durable publication.
	p.hwmCheckpointSaved = nil
	if err := p.writePartitionCheckpoint(p.hwmCheckpointPath, checkpoint, strict); err != nil {
		return err
	}
	p.hwmCheckpointSaved, p.hwmCheckpointStrict = &checkpoint, strict
	p.hwmCheckpointWarning = checkpointWarning{}
	return nil
}

// Explicit flushes and background retries share a warning budget. Failure must
// keep retrying, but an unhealthy filesystem must not generate a log storm.
func (p *Partition) warnHWMCheckpoint(err error) {
	p.hwmCheckpointMu.Lock()
	defer p.hwmCheckpointMu.Unlock()
	if p.hwmCheckpointWarning.allow(err.Error(), time.Now()) {
		util.Warn("failed to persist HWM checkpoint %s: %v", p.hwmCheckpointPath, err)
	}
}

type checkpointWarning struct {
	message string
	last    time.Time
}

func (w *checkpointWarning) allow(message string, now time.Time) bool {
	if message == w.message && now.Sub(w.last) < 30*time.Second {
		return false
	}
	w.message, w.last = message, now
	return true
}

func hwmCheckpointPath(dh types.StorageHandler, partitionID int) string {
	if dh == nil {
		return ""
	}
	segmentPath := dh.GetSegmentPath(0)
	if segmentPath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(segmentPath), fmt.Sprintf("partition_%d.hwm", partitionID))
}

const hwmCheckpointVersion = 2

type hwmCheckpoint struct {
	Version int    `json:"version"`
	HWM     uint64 `json:"hwm"`
}

func loadHWMCheckpoint(path string) (uint64, bool, bool) {
	if path == "" {
		return 0, false, false
	}
	// #nosec G304 -- checkpoint path is derived from the broker-owned partition log directory.
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false, false
	}
	return decodeHWMCheckpoint(data)
}

func decodeHWMCheckpoint(data []byte) (uint64, bool, bool) {
	var checkpoint hwmCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err == nil {
		if checkpoint.Version != hwmCheckpointVersion {
			return 0, false, false
		}
		return checkpoint.HWM, true, true
	}
	hwm, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return 0, false, false
	}
	return hwm, true, false
}

const producerStateCheckpointVersion = 4

type producerStateCheckpoint struct {
	Version       int                                     `json:"version"`
	CoveredOffset uint64                                  `json:"covered_offset"`
	Producers     map[string]producerStateCheckpointEntry `json:"producers"`
}

type producerStateCheckpointEntry struct {
	Epoch  int64  `json:"epoch"`
	Seq    uint64 `json:"seq"`
	Offset uint64 `json:"offset"`
}

func (p *Partition) signalProducerStateCheckpoint() {
	if p.producerStateCh == nil {
		return
	}
	select {
	case p.producerStateCh <- struct{}{}:
	default:
	}
}

func (p *Partition) runProducerStateCheckpointLoop() {
	defer p.producerStateWG.Done()

	ticker := time.NewTicker(producerStateCheckpointInterval)
	defer ticker.Stop()

	dirty := false
	for {
		select {
		case <-p.producerStateCh:
			dirty = true
		case <-ticker.C:
			if dirty {
				if err := p.persistProducerStateCheckpoint(); err != nil {
					util.Warn("failed to persist producer state checkpoint %s: %v", p.producerStatePath, err)
				} else {
					dirty = false
				}
			}
		case <-p.closeCh:
			if err := p.persistProducerStateCheckpoint(); err != nil {
				util.Warn("failed to persist producer state checkpoint %s during shutdown: %v", p.producerStatePath, err)
			}
			return
		}
	}
}

func (p *Partition) loadProducerStateCheckpoint() {
	if p.producerStatePath == "" {
		return
	}
	// #nosec G304 -- checkpoint path is derived from the broker-owned partition log directory.
	data, err := os.ReadFile(p.producerStatePath)
	if err != nil {
		return
	}
	checkpoint, err := decodeProducerStateCheckpoint(data)
	if err != nil {
		util.Warn("ignoring invalid producer state checkpoint %s: %v", p.producerStatePath, err)
		return
	}
	now := time.Now()
	first := p.dh.GetFirstOffset()
	durableTail := p.dh.GetAbsoluteOffset()
	if checkpoint.CoveredOffset < first || checkpoint.CoveredOffset > durableTail {
		util.Warn("ignoring producer state checkpoint %s with invalid covered offset %d outside [%d,%d]", p.producerStatePath, checkpoint.CoveredOffset, first, durableTail)
		return
	}
	p.producerStateMu.Lock()
	defer p.producerStateMu.Unlock()
	p.producerCheckpointSaved = &checkpoint
	p.producerStateCoveredOffset = checkpoint.CoveredOffset
	for producerID, entry := range checkpoint.Producers {
		if producerID == "" || entry.Seq == 0 || entry.Offset < first || entry.Offset >= durableTail {
			continue
		}
		p.producerStateIndex[producerID] = entry
		p.producerState.Store(producerID, &producerEntry{lastEpoch: entry.Epoch, lastSeq: entry.Seq, lastSeen: now})
	}
}

func decodeProducerStateCheckpoint(data []byte) (producerStateCheckpoint, error) {
	var checkpoint producerStateCheckpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		return producerStateCheckpoint{}, fmt.Errorf("decode producer state checkpoint: %w", err)
	}
	if checkpoint.Version != producerStateCheckpointVersion {
		return producerStateCheckpoint{}, fmt.Errorf("unsupported producer state checkpoint version %d; clean bootstrap required", checkpoint.Version)
	}
	if checkpoint.Producers == nil {
		return producerStateCheckpoint{}, fmt.Errorf("producer state checkpoint is missing producers")
	}
	return checkpoint, nil
}

func (p *Partition) persistProducerStateCheckpoint() error {
	p.producerCheckpointMu.Lock()
	defer p.producerCheckpointMu.Unlock()
	if p.BootstrapPending() || p.producerStatePath == "" {
		return nil
	}
	if p.dh != nil {
		p.pruneProducerStateIndex(p.dh.GetFirstOffset())
	}
	return p.persistProducerStateCheckpointLocked(false)
}

// Caller owns producerCheckpointMu. Save the captured image, never the live map.
func (p *Partition) persistProducerStateCheckpointLocked(strict bool) error {
	p.producerStateMu.RLock()
	saved := p.producerCheckpointSaved
	if saved != nil && saved.CoveredOffset == p.producerStateCoveredOffset &&
		maps.Equal(saved.Producers, p.producerStateIndex) && (!strict || p.producerCheckpointStrict) {
		p.producerStateMu.RUnlock()
		return nil
	}
	checkpoint := producerStateCheckpoint{
		Version:       producerStateCheckpointVersion,
		CoveredOffset: p.producerStateCoveredOffset,
		Producers:     maps.Clone(p.producerStateIndex),
	}
	p.producerStateMu.RUnlock()
	p.producerCheckpointSaved = nil
	if err := p.writePartitionCheckpoint(p.producerStatePath, checkpoint, strict); err != nil {
		return err
	}
	p.producerCheckpointSaved, p.producerCheckpointStrict = &checkpoint, strict
	return nil
}

func producerStateCheckpointPath(dh types.StorageHandler, partitionID int) string {
	if dh == nil {
		return ""
	}
	segmentPath := dh.GetSegmentPath(0)
	if segmentPath == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(segmentPath), fmt.Sprintf("partition_%d.producers", partitionID))
}

// GetHWM returns the high water mark in a thread-safe manner.
func (p *Partition) GetHWM() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.HWM
}

func (p *Partition) UpdateLEO(leo uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.BootstrapPending() || p.rollbackError() != nil || p.closed {
		return
	}
	p.LEO.Store(leo)
	p.appendTimeSeeded = false
}

// Close shuts down the partition.
func (p *Partition) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closeCh)
	p.mu.Unlock()
	p.hwmCheckpointWG.Wait()
	p.producerStateWG.Wait()
}

const hwmCheckpointInterval = 250 * time.Millisecond

const producerStateCheckpointInterval = 250 * time.Millisecond

const defaultProducerStateTTL = 30 * time.Minute

func producerStateTTLFromConfig(cfg *config.Config) time.Duration {
	if cfg == nil || cfg.ProducerStateTTLMS <= 0 {
		return defaultProducerStateTTL
	}
	return time.Duration(cfg.ProducerStateTTLMS) * time.Millisecond
}

// cleanStaleProducers removes producer entries that have not been seen within the TTL.
func (p *Partition) cleanStaleProducers() {
	p.visibilityMu.RLock()
	defer p.visibilityMu.RUnlock()
	if p.BootstrapPending() {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	ttl := p.producerStateTTL
	if ttl <= 0 {
		ttl = defaultProducerStateTTL
	}
	cutoff := time.Now().Add(-ttl)
	p.producerState.Range(func(key, value any) bool {
		if entry := value.(*producerEntry); entry.lastSeen.Before(cutoff) {
			p.producerState.Delete(key)
		}
		return true
	})
	if p.dh != nil && p.pruneProducerStateIndex(p.dh.GetFirstOffset()) {
		p.signalProducerStateCheckpoint()
	}
}

// pruneProducerStateIndex bounds fencing and deduplication state to records
// that are still represented in the retained log.
func (p *Partition) pruneProducerStateIndex(retentionFloor uint64) bool {
	if retentionFloor == 0 {
		return false
	}
	pruned := false
	p.producerStateMu.Lock()
	defer p.producerStateMu.Unlock()
	for producerID, entry := range p.producerStateIndex {
		if entry.Offset >= retentionFloor {
			continue
		}
		delete(p.producerStateIndex, producerID)
		p.producerState.Delete(producerID)
		pruned = true
	}
	return pruned
}

// runProducerCleanup periodically evicts stale producer state to bound memory usage.
func (p *Partition) runProducerCleanup() {
	defer p.producerStateWG.Done()
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			p.cleanStaleProducers()
		case <-p.closeCh:
			return
		}
	}
}
