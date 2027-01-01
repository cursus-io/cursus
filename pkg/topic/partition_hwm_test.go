package topic

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type testTransactionDecisionResolver struct {
	state string
	known bool
}

func (r *testTransactionDecisionResolver) TransactionDecision(string, int64) (string, bool) {
	return r.state, r.known
}

type testCoordinatorEpochDecisionResolver struct {
	state            string
	coordinatorEpoch int64
	known            bool
}

func (r *testCoordinatorEpochDecisionResolver) TransactionDecision(string, int64) (string, bool) {
	return r.state, r.known
}

func (r *testCoordinatorEpochDecisionResolver) TransactionDecisionWithCoordinatorEpoch(string, int64) (string, int64, bool) {
	return r.state, r.coordinatorEpoch, r.known
}

func TestTransactionDecisionRejectsMarkerFromPreviousCoordinatorEpoch(t *testing.T) {
	resolver := &testCoordinatorEpochDecisionResolver{
		state:            types.TransactionStateCommitted,
		coordinatorEpoch: 8,
		known:            true,
	}
	key := transactionMarkerKey{transactionalID: "tx-fenced-marker", epoch: 3}
	require.False(t, transactionDecisionMatchesMarker(key, transactionMarkerInfo{
		marker: types.TransactionMarkerCommit, coordinatorEpoch: 7,
	}, resolver))
	require.True(t, transactionDecisionMatchesMarker(key, transactionMarkerInfo{
		marker: types.TransactionMarkerCommit, coordinatorEpoch: 8,
	}, resolver))
}

// TestPartition_RestoresPersistedHWMCheckpoint verifies that distributed recovery
// retains the committed checkpoint instead of exposing the uncommitted tail.
func TestPartition_RestoresPersistedHWMCheckpoint(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1
	cfg.EnabledDistribution = true

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)
	require.NoError(t, p.ReconcileCommittedHWM(0))

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "committed"}))
	require.Equal(t, uint64(1), p.GetHWM())

	leaderBatch := []types.Message{{Payload: "uncommitted"}}
	require.NoError(t, p.EnqueueBatchLeader(leaderBatch))
	p.FlushDisk()
	require.Equal(t, uint64(1), p.GetHWM(), "leader append must not advance HWM before replication commit")
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = restartedDH.Close() }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()

	require.Equal(t, uint64(1), restarted.GetHWM())
	msgs, err := restarted.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "committed", msgs[0].Payload)
}

func TestPartition_ReplacesPersistedHWMCheckpoint(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "first"}))
	p.FlushDisk()
	require.NoError(t, p.EnqueueSync(types.Message{Payload: "second"}))
	p.FlushDisk()
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = restartedDH.Close() }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()

	require.Equal(t, uint64(2), restarted.GetHWM())
}

func TestPartition_RestoresProducerStateCheckpoint(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "first", ProducerID: "producer-1", SeqNum: 1}))
	p.FlushDisk()
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = restartedDH.Close() }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()
	restarted.isIdempotent = true

	require.NoError(t, restarted.EnqueueSync(types.Message{Payload: "duplicate", ProducerID: "producer-1", SeqNum: 1}))
	msgs, err := restarted.ReadMessages(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "first", msgs[0].Payload)

	require.NoError(t, restarted.EnqueueSync(types.Message{Payload: "second", ProducerID: "producer-1", SeqNum: 2}))
	msgs, err = restarted.ReadMessages(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	require.Equal(t, "second", msgs[1].Payload)
}

func TestPartition_RecoversProducerStateFromLogWithoutCheckpoint(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)

	msg := types.Message{Payload: "first", ProducerID: "producer-1", SeqNum: 1, TransactionalID: "tx-1", TransactionState: types.TransactionStateCommitted}
	require.NoError(t, p.EnqueueSyncIdempotent(msg))
	p.FlushDisk()
	checkpointPath := p.producerStatePath
	p.Close()
	require.NoError(t, dh.Close())
	require.NoError(t, os.Remove(checkpointPath))

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = restartedDH.Close() }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()
	require.NoError(t, restarted.RecoverProducerStateFromLog())

	retry := types.Message{Payload: "duplicate", ProducerID: "producer-1", SeqNum: 1, TransactionalID: "tx-1", TransactionState: types.TransactionStateCommitted}
	require.NoError(t, restarted.EnqueueSyncIdempotent(retry))
	msgs, err := restarted.ReadMessages(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "first", msgs[0].Payload)
}

func TestDecodeProducerStateCheckpointRequiresVersionFour(t *testing.T) {
	_, err := decodeProducerStateCheckpoint([]byte(`{"producer-1":1}`))
	require.ErrorContains(t, err, "clean bootstrap required")

	_, err = decodeProducerStateCheckpoint([]byte(`{"version":2,"producers":{"producer-1":{"epoch":3,"seq":7}}}`))
	require.ErrorContains(t, err, "unsupported producer state checkpoint version 2")

	_, err = decodeProducerStateCheckpoint([]byte(`{"version":3,"producers":{"producer-1":{"epoch":3,"seq":7,"offset":11}}}`))
	require.ErrorContains(t, err, "unsupported producer state checkpoint version 3")

	checkpoint, err := decodeProducerStateCheckpoint([]byte(`{"version":4,"covered_offset":11,"producers":{"producer-1":{"epoch":3,"seq":7,"offset":11}}}`))
	require.NoError(t, err)
	require.Equal(t, producerStateCheckpointVersion, checkpoint.Version)
	require.Equal(t, uint64(11), checkpoint.CoveredOffset)
	require.Equal(t, producerStateCheckpointEntry{Epoch: 3, Seq: 7, Offset: 11}, checkpoint.Producers["producer-1"])
}

func TestPartition_ProducerEpochFencing(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = dh.Close() }()
	p := NewPartition(0, "orders", dh, nil, cfg)
	defer p.Close()
	p.isIdempotent = true

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "epoch-10", ProducerID: "producer-1", Epoch: 10, SeqNum: 1}))
	require.NoError(t, p.EnqueueSync(types.Message{Payload: "epoch-11", ProducerID: "producer-1", Epoch: 11, SeqNum: 1}))
	require.Error(t, p.EnqueueSync(types.Message{Payload: "stale-epoch", ProducerID: "producer-1", Epoch: 10, SeqNum: 2}))

	msgs, err := p.ReadMessages(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	require.Equal(t, "epoch-10", msgs[0].Payload)
	require.Equal(t, "epoch-11", msgs[1].Payload)
}
func TestPartition_EnqueueBatchLeaderUsesSingleBatchWrite(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("WriteBatch", mock.Anything).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	batch := []types.Message{
		{Payload: "one", ProducerID: "producer-1", SeqNum: 1},
		{Payload: "two", ProducerID: "producer-1", SeqNum: 2},
	}
	require.NoError(t, p.EnqueueBatchLeader(batch))

	require.Equal(t, uint64(0), batch[0].Offset)
	require.Equal(t, uint64(1), batch[1].Offset)
	require.Equal(t, uint64(2), p.NextOffset())
	require.Equal(t, uint64(0), p.GetHWM(), "leader append must not advance HWM before replication commit")

	diskBatch := dh.Calls[1].Arguments.Get(0).([]types.DiskMessage)
	require.Len(t, diskBatch, 2)
	require.Equal(t, uint64(0), diskBatch[0].Offset)
	require.Equal(t, uint64(1), diskBatch[1].Offset)
	dh.AssertNotCalled(t, "AppendMessage", mock.Anything, mock.Anything, mock.Anything)
}

func TestPartition_InitialLEOMatchesStorageNextOffset(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(7)).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	require.Equal(t, uint64(7), p.NextOffset())
	require.Equal(t, uint64(7), p.GetHWM())
	dh.AssertExpectations(t)
}

func TestPartition_ReplicaAppendSeparatesDurableTailFromCommitWatermark(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	msg := types.Message{Offset: 0, Payload: "replicated", ProducerID: "producer-1", SeqNum: 1}
	dh.On("WriteBatch", mock.MatchedBy(func(got []types.DiskMessage) bool {
		return len(got) == 1 && got[0].Offset == 0 && got[0].Payload == "replicated"
	})).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	require.NoError(t, p.ReplicaAppend([]types.Message{msg}))
	require.Equal(t, uint64(1), p.NextOffset())
	require.Equal(t, uint64(0), p.GetHWM(), "replica append must remain invisible until commit metadata arrives")

	require.Error(t, p.ApplyReplicaHWM(2))
	require.NoError(t, p.ApplyReplicaHWM(1))
	require.Equal(t, uint64(1), p.GetHWM())
	dh.AssertExpectations(t)
}

func TestPartition_ReplicaAppendRetryIsIdempotentAndRejectsConflictOrGap(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	msg := types.Message{Offset: 0, Payload: "replicated", ProducerID: "producer-1", SeqNum: 1}
	dh.On("WriteBatch", mock.Anything).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	require.NoError(t, p.ReplicaAppend([]types.Message{msg}))

	dh.On("ReadMessages", uint64(0), 1).Return([]types.Message{msg}, nil).Once()
	require.NoError(t, p.ReplicaAppend([]types.Message{msg}), "an identical retry must be a no-op")
	dh.AssertNumberOfCalls(t, "WriteBatch", 1)

	dh.On("ReadMessages", uint64(0), 1).Return([]types.Message{{Offset: 0, Payload: "different"}}, nil).Once()
	require.ErrorIs(t, p.ReplicaAppend([]types.Message{msg}), ErrReplicaOffsetConflict)
	gapErr := p.ReplicaAppend([]types.Message{{Offset: 2, Payload: "gap"}})
	require.ErrorIs(t, gapErr, ErrReplicaOffsetGap)
	require.ErrorContains(t, gapErr, "offset gap")
	dh.AssertExpectations(t)
}

func TestPartition_ReplicaConflictRequiresDurableEvidence(t *testing.T) {
	readErr := errors.New("disk read failed")
	for _, tc := range []struct {
		name     string
		existing []types.Message
		readErr  error
		conflict bool
	}{
		{name: "missing stored offset", conflict: true},
		{name: "different stored record", existing: []types.Message{{Offset: 0, Payload: "old"}}, conflict: true},
		{name: "read failure", readErr: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dh := new(MockStorageHandler)
			dh.On("GetLatestOffset").Return(uint64(1)).Once()
			dh.On("ReadMessages", uint64(0), 1).Return(tc.existing, tc.readErr).Once()
			p := NewPartition(0, "orders", dh, nil, config.DefaultConfig())
			err := p.ReplicaAppend([]types.Message{{Offset: 0, Payload: "new"}})
			require.Error(t, err)
			require.Equal(t, tc.conflict, errors.Is(err, ErrReplicaOffsetConflict))
			if tc.readErr != nil {
				require.ErrorIs(t, err, readErr)
			}
			require.Equal(t, uint64(1), p.NextOffset())
			dh.AssertNotCalled(t, "WriteBatch", mock.Anything)
			dh.AssertExpectations(t)
		})
	}

	t.Run("inconsistent request does not quarantine replica", func(t *testing.T) {
		dh := new(MockStorageHandler)
		dh.On("GetLatestOffset").Return(uint64(0)).Once()
		p := NewPartition(0, "orders", dh, nil, config.DefaultConfig())
		err := p.ReplicaAppend([]types.Message{{Offset: 0, Payload: "a"}, {Offset: 0, Payload: "b"}})
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrReplicaOffsetConflict)
		require.Zero(t, p.NextOffset())
		dh.AssertNotCalled(t, "WriteBatch", mock.Anything)
	})
}

func TestPartition_ReplicaAppendPreservesRequestIdempotenceForPromotion(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("WriteBatch", mock.Anything).Return(nil).Once()
	p := NewPartition(0, "orders", dh, nil, cfg)
	replicated := []types.Message{{
		Offset: 0, Payload: "replicated", ProducerID: "producer-1", SeqNum: 1, Epoch: 7,
	}}
	require.NoError(t, p.ReplicaAppendWithMode(replicated, true))

	retry := []types.Message{{
		Payload: "replicated", ProducerID: "producer-1", SeqNum: 1, Epoch: 7,
	}}
	require.NoError(t, p.EnqueueBatchLeaderWithMode(retry, true))
	require.Equal(t, uint64(1), p.NextOffset(), "promoted follower appended an idempotent retry")
	dh.AssertNumberOfCalls(t, "WriteBatch", 1)
}

func TestPartition_ReconcileCommittedHWMTruncatesUncommittedTail(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "committed"}))
	p.FlushDisk()
	uncommitted := []types.Message{
		{Payload: "open", ProducerID: "txn-producer", SeqNum: 1, TransactionalID: "tx-tail", TransactionState: types.TransactionStateOpen},
		{Payload: "marker", ProducerID: "txn-producer", SeqNum: 2, TransactionalID: "tx-tail", TransactionMarker: types.TransactionMarkerCommit},
	}
	require.NoError(t, p.EnqueueBatchLeader(uncommitted))
	p.FlushDisk()
	require.Equal(t, uint64(3), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())

	require.NoError(t, p.ReconcileCommittedHWM(1))
	p.FlushDisk()
	require.Equal(t, uint64(1), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())
	msgs, err := p.ReadMessages(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "committed", msgs[0].Payload)

	replacement := []types.Message{{Payload: "replacement"}}
	require.NoError(t, p.EnqueueBatchLeader(replacement))
	require.Equal(t, uint64(1), replacement[0].Offset)
	require.NoError(t, p.ApplyReplicaHWM(2))
	p.FlushDisk()
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, restartedDH.Close()) }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()
	require.Equal(t, uint64(2), restarted.GetHWM())
	msgs, err = restarted.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	require.Equal(t, "replacement", msgs[1].Payload)
}

func TestPartition_ReconciliationPendingBlocksWritesUntilSuccessfulRepair(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)
	t.Cleanup(func() {
		p.Close()
		require.NoError(t, dh.Close())
	})

	p.MarkReconciliationPending(errors.New("storage repair failed"))
	require.ErrorContains(t, p.RecoveryError(), "committed HWM reconciliation pending")
	require.ErrorContains(t, p.EnqueueBatchLeader([]types.Message{{Payload: "blocked"}}), "partition recovery incomplete")

	require.NoError(t, p.ReconcileCommittedHWM(0))
	require.NoError(t, p.RecoveryError())
	require.NoError(t, p.EnqueueBatchLeader([]types.Message{{Payload: "after-repair"}}))
}

func TestPartition_TruncateReplicaTailPreservesCommittedHWM(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)
	t.Cleanup(func() {
		p.Close()
		require.NoError(t, dh.Close())
	})

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "committed"}))
	require.NoError(t, p.EnqueueBatchLeader([]types.Message{{Payload: "tail-1"}, {Payload: "tail-2"}}))
	require.Equal(t, uint64(3), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())

	require.ErrorContains(t, p.TruncateReplicaTail(0), "crosses committed HWM")
	require.Equal(t, uint64(3), p.NextOffset())
	require.NoError(t, p.TruncateReplicaTail(2))
	require.Equal(t, uint64(2), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())
}

func TestPartition_ApplyReplicaRollbackPersistsLowerRecoveryBoundary(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.EnabledDistribution = true
	cfg.DiskFlushIntervalMS = 1
	cfg.DiskMinFreeBytes = 1
	cfg.DiskMinFreePercent = 0.1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(0)
	require.NoError(t, p.EnqueueBatchLeader([]types.Message{
		{Payload: "common"}, {Payload: "divergent-1"}, {Payload: "divergent-2"},
	}))
	require.NoError(t, p.ApplyReplicaHWM(3))
	require.NoError(t, p.ApplyReplicaRollback(1))
	require.Equal(t, uint64(1), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())
	p.FlushDisk()
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, restartedDH.Close()) }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()
	require.Equal(t, uint64(1), restarted.NextOffset())
	require.Equal(t, uint64(1), restarted.GetHWM())
	require.True(t, restarted.HWMKnown())
}

func TestPartition_ApplyReplicaRollbackKeepsWatermarksConsistentAfterRecoveryFailure(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true

	storage := new(MockStorageHandler)
	storage.On("GetLatestOffset").Return(uint64(3)).Once()
	storage.On("TruncateTo", uint64(1)).Return(nil).Once()
	storage.On("GetFirstOffset").Return(uint64(0)).Once()
	storage.On("GetAbsoluteOffset").Return(uint64(1)).Once()
	storage.On("ReadMessages", uint64(0), 1024).Return(nil, errors.New("injected recovery read failure")).Once()

	p := NewPartition(0, "orders", storage, nil, cfg)
	p.SetHWM(3)
	err := p.ApplyReplicaRollback(1)
	require.ErrorContains(t, err, "injected recovery read failure")
	require.Equal(t, uint64(1), p.NextOffset())
	require.Equal(t, uint64(1), p.GetHWM())
	require.True(t, p.HWMKnown())
	require.ErrorContains(t, p.RecoveryError(), "injected recovery read failure")
	storage.AssertExpectations(t)
}

func TestPartition_ReconcileCommittedHWMPersistsClearedProducerCheckpoint(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)

	batch := []types.Message{
		{Payload: "committed", ProducerID: "producer-1", Epoch: 7, SeqNum: 1},
		{Payload: "uncommitted", ProducerID: "producer-1", Epoch: 7, SeqNum: 2},
	}
	require.NoError(t, p.EnqueueBatchLeaderWithMode(batch, true))
	require.NoError(t, p.ApplyReplicaHWM(1))
	p.FlushDisk()

	before, err := os.ReadFile(p.producerStatePath)
	require.NoError(t, err)
	checkpoint, err := decodeProducerStateCheckpoint(before)
	require.NoError(t, err)
	require.Equal(t, producerStateCheckpointEntry{Epoch: 7, Seq: 2, Offset: 1}, checkpoint.Producers["producer-1"])

	require.NoError(t, p.ReconcileCommittedHWM(1))
	after, err := os.ReadFile(p.producerStatePath)
	require.NoError(t, err)
	checkpoint, err = decodeProducerStateCheckpoint(after)
	require.NoError(t, err)
	require.Equal(t, producerStateCheckpointEntry{Epoch: 7, Seq: 1, Offset: 0}, checkpoint.Producers["producer-1"], "persist the rebuilt retained state, excluding the truncated tail")
	recovered, ok := p.lookupProducerState("producer-1")
	require.True(t, ok)
	require.Equal(t, producerStateCheckpointEntry{Epoch: 7, Seq: 1, Offset: 0}, recovered)

	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, restartedDH.Close()) }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()
	require.NoError(t, restarted.RecoverProducerStateFromLog())

	require.NoError(t, restarted.EnqueueSyncIdempotent(types.Message{
		Payload: "duplicate", ProducerID: "producer-1", Epoch: 7, SeqNum: 1,
	}))
	require.Equal(t, uint64(1), restarted.NextOffset())
	require.NoError(t, restarted.EnqueueSyncIdempotent(types.Message{
		Payload: "replacement", ProducerID: "producer-1", Epoch: 7, SeqNum: 2,
	}))
	require.Equal(t, uint64(2), restarted.NextOffset())
}

func TestPartition_ReplicationMutationBlocksStaleCommittedHWMReconcile(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dh.Close()) })
	p := NewPartition(0, "orders", dh, nil, cfg)
	t.Cleanup(p.Close)

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "committed"}))
	releaseMutation := p.BeginReplicationMutation()
	require.NoError(t, p.EnqueueBatchLeader([]types.Message{{Payload: "in-flight"}}))

	reconcileResult := make(chan error, 1)
	go func() {
		reconcileResult <- p.ReconcileCommittedHWM(1)
	}()
	select {
	case reconcileErr := <-reconcileResult:
		t.Fatalf("reconcile bypassed replication mutation fence: %v", reconcileErr)
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, p.ApplyReplicaHWM(2))
	releaseMutation()
	select {
	case reconcileErr := <-reconcileResult:
		require.ErrorContains(t, reconcileErr, "committed HWM regression")
	case <-time.After(time.Second):
		t.Fatal("stale reconcile did not resume after replication mutation completed")
	}
	require.Equal(t, uint64(2), p.NextOffset())
	require.Equal(t, uint64(2), p.GetHWM())
}

func TestPartition_ReconcileSnapshotHWMPreservesLaterCommittedData(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1
	dh, err := disk.NewDiskHandler(cfg, "snapshot-hwm", 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dh.Close() })
	p := NewPartition(0, "snapshot-hwm", dh, nil, cfg)
	t.Cleanup(p.Close)

	require.NoError(t, p.EnqueueBatchLeader([]types.Message{
		{Payload: "snapshot"},
		{Payload: "later-commit"},
		{Payload: "uncommitted"},
	}))
	p.SetHWM(2)
	require.NoError(t, p.ReconcileSnapshotHWM(1))
	require.True(t, p.SnapshotRecoveryPending())
	require.ErrorContains(t, p.ReconcileCommittedHWM(2), "snapshot replay is still pending")
	require.NoError(t, p.ReconcileSnapshotHWM(1), "the same snapshot boundary must be idempotent")
	require.NoError(t, p.ReconcileSnapshotHWM(2), "a newer installed snapshot advances the staged boundary")
	require.ErrorContains(t, p.ReconcileSnapshotHWM(0), "snapshot recovery boundary changed")
	require.Equal(t, uint64(3), p.NextOffset())
	require.Equal(t, uint64(2), p.GetHWM())
	require.ErrorContains(t, p.FinalizeSnapshotRecovery(1), "committed HWM regression")
	require.True(t, p.SnapshotRecoveryPending(), "a stale final boundary must preserve recovery state")
	require.NoError(t, p.ApplyReplicaHWM(2))
	require.NoError(t, p.FinalizeSnapshotRecovery(2))
	require.False(t, p.SnapshotRecoveryPending())
	require.Equal(t, uint64(3), p.NextOffset(), "finalization must preserve a possibly committed tail")
	require.Equal(t, uint64(2), p.GetHWM())
	messages, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, messages, 2)

	require.NoError(t, p.EnqueueBatchLeader([]types.Message{{Payload: "post-recovery-commit"}}))
	require.NoError(t, p.ReconcileSnapshotHWM(1))
	require.NoError(t, p.ApplyReplicaHWM(3))
	require.ErrorContains(t, p.FinalizeSnapshotRecovery(2), "committed HWM regression")
	require.True(t, p.SnapshotRecoveryPending(), "an applied replay HWM must not be truncated by stale finalization")
	require.NoError(t, p.FinalizeSnapshotRecovery(3))
	require.False(t, p.SnapshotRecoveryPending())
	require.Equal(t, uint64(4), p.NextOffset())
	require.Equal(t, uint64(3), p.GetHWM())
	require.NoError(t, p.ReconcileCommittedHWM(3))
	require.Equal(t, uint64(3), p.NextOffset())
}

func TestPartition_EnqueueBatchLeaderDoesNotAdvanceStateOnWriteFailure(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("WriteBatch", mock.Anything).Return(errors.New("disk unavailable")).Once()
	dh.On("WriteBatch", mock.Anything).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	failedBatch := []types.Message{{Payload: "one", ProducerID: "producer-1", SeqNum: 1}}
	require.Error(t, p.EnqueueBatchLeader(failedBatch))
	require.Equal(t, uint64(0), failedBatch[0].Offset)
	require.Equal(t, uint64(0), p.NextOffset())

	retryBatch := []types.Message{{Payload: "one", ProducerID: "producer-1", SeqNum: 1}}
	require.NoError(t, p.EnqueueBatchLeader(retryBatch))
	require.Equal(t, uint64(0), retryBatch[0].Offset)
	require.Equal(t, uint64(1), p.NextOffset())
}

func TestPartition_RejectsNewProducerSequenceGap(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	require.Error(t, p.EnqueueSync(types.Message{Payload: "gap", ProducerID: "producer-1", SeqNum: 2}))
}

func TestPartition_EnqueueBatchLeaderStagesProducerState(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("WriteBatch", mock.MatchedBy(func(batch []types.DiskMessage) bool {
		return len(batch) == 2 && batch[0].SeqNum == 1 && batch[1].SeqNum == 2
	})).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	batch := []types.Message{
		{Payload: "one", ProducerID: "producer-1", SeqNum: 1},
		{Payload: "two", ProducerID: "producer-1", SeqNum: 2},
	}
	require.NoError(t, p.EnqueueBatchLeader(batch))
	dh.AssertExpectations(t)
}

func TestPartition_EnqueueBatchLeaderRejectsSequenceGapWithinBatch(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	batch := []types.Message{
		{Payload: "one", ProducerID: "producer-1", SeqNum: 1},
		{Payload: "gap", ProducerID: "producer-1", SeqNum: 3},
	}
	require.Error(t, p.EnqueueBatchLeader(batch))
	dh.AssertNotCalled(t, "WriteBatch", mock.Anything)
}

func TestPartition_EnqueueBatchLeaderSkipsDuplicateWithinBatch(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("WriteBatch", mock.MatchedBy(func(batch []types.DiskMessage) bool {
		return len(batch) == 1 && batch[0].SeqNum == 1
	})).Return(nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.isIdempotent = true

	batch := []types.Message{
		{Payload: "one", ProducerID: "producer-1", SeqNum: 1},
		{Payload: "duplicate", ProducerID: "producer-1", SeqNum: 1},
	}
	require.NoError(t, p.EnqueueBatchLeader(batch))
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedReturnsOutOfRangeWhenEarliestEqualsHWM(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(5)).Once()
	dh.On("GetFirstOffset").Return(uint64(5)).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(5)

	_, err := p.ReadCommitted(4, 10)
	var offsetErr *types.OffsetOutOfRangeError
	require.ErrorAs(t, err, &offsetErr)
}
func TestPartition_ReadCommittedStopsAtUnresolvedOpenTransaction(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(5)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	dh.On("ReadMessages", uint64(0), 1).Return([]types.Message{
		{Offset: 0, Payload: "plain"},
		{Offset: 1, Payload: "open", TransactionalID: "tx-open", TransactionState: types.TransactionStateOpen},
		{Offset: 2, Payload: "committed", TransactionalID: "tx-commit", TransactionState: types.TransactionStateCommitted},
		{Offset: 3, Payload: "marker", TransactionalID: "tx-commit", TransactionMarker: types.TransactionMarkerCommit},
		{Offset: 4, Payload: "aborted", TransactionalID: "tx-abort", TransactionState: types.TransactionStateAborted},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(5)
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-open", TransactionState: types.TransactionStateOpen})

	msgs, err := p.ReadCommitted(0, 5)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "plain", msgs[0].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedUsesTransactionMarkers(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(6)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	dh.On("ReadMessages", uint64(0), 6).Return([]types.Message{
		{Offset: 0, Payload: "before"},
		{Offset: 1, Payload: "committed-by-marker", TransactionalID: "tx-commit", TransactionState: types.TransactionStateOpen},
		{Offset: 2, Payload: "commit-marker", TransactionalID: "tx-commit", TransactionMarker: types.TransactionMarkerCommit},
		{Offset: 3, Payload: "aborted-by-marker", TransactionalID: "tx-abort", TransactionState: types.TransactionStateOpen},
		{Offset: 4, Payload: "abort-marker", TransactionalID: "tx-abort", TransactionMarker: types.TransactionMarkerAbort},
		{Offset: 5, Payload: "after"},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(6)
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-commit", TransactionState: types.TransactionStateOpen})
	p.indexTransactionMessage(types.Message{Offset: 2, TransactionalID: "tx-commit", TransactionMarker: types.TransactionMarkerCommit})
	p.indexTransactionMessage(types.Message{Offset: 3, TransactionalID: "tx-abort", TransactionState: types.TransactionStateOpen})
	p.indexTransactionMessage(types.Message{Offset: 4, TransactionalID: "tx-abort", TransactionMarker: types.TransactionMarkerAbort})

	msgs, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	require.Equal(t, "before", msgs[0].Payload)
	require.Equal(t, "committed-by-marker", msgs[1].Payload)
	require.Equal(t, "after", msgs[2].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedWaitsForCoordinatorCommitDecision(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(3)).Times(4)
	dh.On("GetFirstOffset").Return(uint64(0)).Times(4)
	dh.On("ReadMessages", uint64(0), 3).Return([]types.Message{
		{Offset: 0, Payload: "transactional", TransactionalID: "tx-decision", TransactionState: types.TransactionStateOpen, Epoch: 4},
		{Offset: 1, Payload: "commit-marker", TransactionalID: "tx-decision", TransactionMarker: types.TransactionMarkerCommit, Epoch: 4},
		{Offset: 2, Payload: "after"},
	}, nil).Once()
	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(3)
	p.indexTransactionMessage(types.Message{Offset: 0, TransactionalID: "tx-decision", TransactionState: types.TransactionStateOpen, Epoch: 4})
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-decision", TransactionMarker: types.TransactionMarkerCommit, Epoch: 4})
	resolver := &testTransactionDecisionResolver{state: "committing", known: true}
	p.SetTransactionDecisionResolver(resolver)

	require.Equal(t, uint64(0), p.LastStableOffset())
	msgs, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Empty(t, msgs)

	resolver.state = types.TransactionStateCommitted
	require.Equal(t, uint64(3), p.LastStableOffset())
	msgs, err = p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 2)
	require.Equal(t, "transactional", msgs[0].Payload)
	require.Equal(t, "after", msgs[1].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedUsesIndexedMarkerOutsideSmallPage(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(3)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	// The commit marker is indexed but lies outside the requested one-record
	// page. Visibility must not require decoding that marker again.
	dh.On("ReadMessages", uint64(0), 1).Return([]types.Message{
		{Offset: 0, Payload: "committed-by-marker", TransactionalID: "tx-commit", TransactionState: types.TransactionStateOpen},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(3)

	p.indexTransactionMessage(types.Message{Offset: 0, TransactionalID: "tx-commit", TransactionState: types.TransactionStateOpen})
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-commit", TransactionMarker: types.TransactionMarkerCommit})
	msgs, err := p.ReadCommitted(0, 1)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "committed-by-marker", msgs[0].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedRequiresMarkerForTransactionalRecord(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(2)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	dh.On("ReadMessages", uint64(0), 2).Return([]types.Message{
		{Offset: 0, Payload: "committed-state-without-marker", TransactionalID: "tx-state", TransactionState: types.TransactionStateCommitted},
		{Offset: 1, Payload: "plain"},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(2)

	msgs, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "plain", msgs[0].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedSeparatesMarkersByEpoch(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(4)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	dh.On("ReadMessages", uint64(0), 2).Return([]types.Message{
		{Offset: 0, Payload: "epoch0", TransactionalID: "tx-reused", TransactionState: types.TransactionStateOpen, Epoch: 0},
		{Offset: 1, Payload: "epoch0-marker", TransactionalID: "tx-reused", TransactionMarker: types.TransactionMarkerCommit, Epoch: 0},
		{Offset: 2, Payload: "epoch1-open", TransactionalID: "tx-reused", TransactionState: types.TransactionStateOpen, Epoch: 1},
		{Offset: 3, Payload: "after"},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(4)
	p.indexTransactionMessage(types.Message{Offset: 0, TransactionalID: "tx-reused", TransactionState: types.TransactionStateOpen, Epoch: 0})
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-reused", TransactionMarker: types.TransactionMarkerCommit, Epoch: 0})
	p.indexTransactionMessage(types.Message{Offset: 2, TransactionalID: "tx-reused", TransactionState: types.TransactionStateOpen, Epoch: 1})

	msgs, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Equal(t, "epoch0", msgs[0].Payload)
	dh.AssertExpectations(t)
}

func TestPartition_ReadCommittedIgnoresMarkerBeforeRecord(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(3)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()
	dh.On("ReadMessages", uint64(0), 1).Return([]types.Message{
		{Offset: 0, Payload: "early-marker", TransactionalID: "tx-order", TransactionMarker: types.TransactionMarkerCommit, Epoch: 0},
		{Offset: 1, Payload: "late-record", TransactionalID: "tx-order", TransactionState: types.TransactionStateOpen, Epoch: 0},
		{Offset: 2, Payload: "after"},
	}, nil).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(3)
	p.indexTransactionMessage(types.Message{Offset: 0, TransactionalID: "tx-order", TransactionMarker: types.TransactionMarkerCommit, Epoch: 0})
	p.indexTransactionMessage(types.Message{Offset: 1, TransactionalID: "tx-order", TransactionState: types.TransactionStateOpen, Epoch: 0})

	msgs, err := p.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Empty(t, msgs)
	dh.AssertExpectations(t)
}

func TestPartition_LastStableOffsetUsesTransactionIndex(t *testing.T) {
	cfg := config.DefaultConfig()
	dh := new(MockStorageHandler)
	dh.On("GetLatestOffset").Return(uint64(0)).Once()
	dh.On("GetFlushedOffset").Return(uint64(6)).Once()
	dh.On("GetFirstOffset").Return(uint64(0)).Once()

	p := NewPartition(0, "orders", dh, nil, cfg)
	p.SetHWM(6)
	p.indexTransactionMessage(types.Message{
		Offset:           1,
		TransactionalID:  "tx-open",
		TransactionState: types.TransactionStateOpen,
	})
	p.indexTransactionMessage(types.Message{
		Offset:           3,
		TransactionalID:  "tx-committed",
		TransactionState: types.TransactionStateOpen,
	})
	p.indexTransactionMessage(types.Message{
		Offset:            4,
		TransactionalID:   "tx-committed",
		TransactionMarker: types.TransactionMarkerCommit,
	})

	require.Equal(t, uint64(1), p.LastStableOffset())
	dh.AssertExpectations(t)
}

func TestPartition_LastStableOffsetRestoresTransactionIndexFromLog(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 1

	dh, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	p := NewPartition(0, "orders", dh, nil, cfg)

	require.NoError(t, p.EnqueueSync(types.Message{Payload: "plain"}))
	require.NoError(t, p.EnqueueSyncIdempotent(types.Message{
		Payload:          "open",
		TransactionalID:  "tx-open",
		TransactionState: types.TransactionStateOpen,
		ProducerID:       "producer-open",
		Epoch:            1,
		SeqNum:           1,
	}))
	require.NoError(t, p.EnqueueSyncIdempotent(types.Message{
		Payload:          "committed",
		TransactionalID:  "tx-committed",
		TransactionState: types.TransactionStateOpen,
		ProducerID:       "producer-committed",
		Epoch:            2,
		SeqNum:           1,
	}))
	require.NoError(t, p.EnqueueSyncIdempotent(types.Message{
		Payload:           "commit-marker",
		TransactionalID:   "tx-committed",
		TransactionMarker: types.TransactionMarkerCommit,
		ProducerID:        "producer-committed",
		Epoch:             2,
		SeqNum:            2,
	}))
	p.FlushDisk()
	p.Close()
	require.NoError(t, dh.Close())

	restartedDH, err := disk.NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	defer func() { _ = restartedDH.Close() }()
	restarted := NewPartition(0, "orders", restartedDH, nil, cfg)
	defer restarted.Close()

	require.Equal(t, uint64(1), restarted.LastStableOffset())
}

type durableBatchMockStorage struct {
	*MockStorageHandler
}

func (m *durableBatchMockStorage) WriteBatchSync(batch []types.DiskMessage) error {
	args := m.Called(batch)
	return args.Error(0)
}

func TestPartition_ReplicaAppendUsesOneDurableWriteForLargeBatch(t *testing.T) {
	cfg := config.DefaultConfig()
	base := new(MockStorageHandler)
	base.On("GetLatestOffset").Return(uint64(0)).Once()
	storage := &durableBatchMockStorage{MockStorageHandler: base}
	messages := make([]types.Message, 1000)
	for i := range messages {
		messages[i] = types.Message{
			Offset:     uint64(i),
			Payload:    "replicated",
			ProducerID: "producer-1",
			SeqNum:     uint64(i + 1),
		}
	}
	storage.On("WriteBatchSync", mock.MatchedBy(func(batch []types.DiskMessage) bool {
		return len(batch) == len(messages) && batch[0].Offset == 0 && batch[len(batch)-1].Offset == 999
	})).Return(nil).Once()

	p := NewPartition(0, "orders", storage, nil, cfg)
	require.NoError(t, p.ReplicaAppend(messages))
	require.Equal(t, uint64(1000), p.NextOffset())
	require.Equal(t, uint64(0), p.GetHWM(), "replication must not advance the commit watermark")
	storage.AssertNumberOfCalls(t, "WriteBatchSync", 1)
	storage.AssertNotCalled(t, "WriteBatch", mock.Anything)
	storage.AssertNotCalled(t, "AppendMessageWithOffset", mock.Anything, mock.Anything, mock.Anything)
	storage.AssertExpectations(t)
}

func TestPartition_ClusterReplicaAppendCanDeferSyncUntilBackgroundFlush(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	cfg.FlushSyncOnAck = false
	base := new(MockStorageHandler)
	base.On("GetLatestOffset").Return(uint64(0)).Once()
	storage := &durableBatchMockStorage{MockStorageHandler: base}
	storage.On("WriteBatch", mock.MatchedBy(func(batch []types.DiskMessage) bool {
		return len(batch) == 2 && batch[0].Offset == 0 && batch[1].Offset == 1
	})).Return(nil).Once()

	p := NewPartition(0, "orders", storage, nil, cfg)
	records := []types.Message{{Offset: 0, Payload: "one"}, {Offset: 1, Payload: "two"}}
	require.NoError(t, p.ReplicaAppend(records))
	require.Equal(t, uint64(2), p.NextOffset())
	storage.AssertNumberOfCalls(t, "WriteBatch", 1)
	storage.AssertNotCalled(t, "WriteBatchSync", mock.Anything)
	storage.AssertExpectations(t)
}

func TestPartition_ClusterLeaderAppendCanDeferSyncUntilBackgroundFlush(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	cfg.FlushSyncOnAck = false
	base := new(MockStorageHandler)
	base.On("GetLatestOffset").Return(uint64(0)).Once()
	storage := &durableBatchMockStorage{MockStorageHandler: base}
	storage.On("WriteBatch", mock.MatchedBy(func(batch []types.DiskMessage) bool {
		return len(batch) == 2 && batch[0].Offset == 0 && batch[1].Offset == 1
	})).Return(nil).Once()

	p := NewPartition(0, "orders", storage, nil, cfg)
	p.hwmAuthoritative = true
	records := []types.Message{{Payload: "one"}, {Payload: "two"}}
	require.NoError(t, p.EnqueueBatchLeader(records))
	require.Equal(t, uint64(2), p.NextOffset())
	storage.AssertNumberOfCalls(t, "WriteBatch", 1)
	storage.AssertNotCalled(t, "WriteBatchSync", mock.Anything)
	storage.AssertExpectations(t)
}

func TestPartition_FlushOnAckHonorsClusterPolicy(t *testing.T) {
	t.Run("deferred", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.EnabledDistribution = true
		cfg.FlushSyncOnAck = false
		storage := new(MockStorageHandler)
		storage.On("GetLatestOffset").Return(uint64(0)).Once()

		p := NewPartition(0, "orders", storage, nil, cfg)
		p.FlushOnAck()

		storage.AssertNotCalled(t, "Flush")
	})

	t.Run("synchronous", func(t *testing.T) {
		cfg := config.DefaultConfig()
		cfg.EnabledDistribution = true
		storage := new(MockStorageHandler)
		storage.On("GetLatestOffset").Return(uint64(0)).Once()
		storage.On("Flush").Once()

		p := NewPartition(0, "orders", storage, nil, cfg)
		p.FlushOnAck()

		storage.AssertExpectations(t)
	})
}

func TestPartition_ReplicaAppendDoesNotAdvanceStateWhenDurableBatchFails(t *testing.T) {
	cfg := config.DefaultConfig()
	base := new(MockStorageHandler)
	base.On("GetLatestOffset").Return(uint64(0)).Once()
	storage := &durableBatchMockStorage{MockStorageHandler: base}
	storage.On("WriteBatchSync", mock.Anything).Return(errors.New("disk unavailable")).Once()

	p := NewPartition(0, "orders", storage, nil, cfg)
	err := p.ReplicaAppend([]types.Message{{
		Offset: 0, Payload: "replicated", ProducerID: "producer-1", SeqNum: 1,
	}})
	require.ErrorContains(t, err, "replica batch append failed")
	require.Equal(t, uint64(0), p.NextOffset())
	require.Equal(t, uint64(0), p.GetHWM())
	storage.AssertExpectations(t)
}

type committedAckFlushStorage struct{ *MockStorageHandler }

func (s *committedAckFlushStorage) FlushCommittedData(hwm uint64) {
	s.Called(hwm)
}

func TestPartition_FlushOnAckUsesCurrentCommittedDataFence(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	base := new(MockStorageHandler)
	base.On("GetLatestOffset").Return(uint64(0)).Once()
	storage := &committedAckFlushStorage{base}
	p := NewPartition(0, "orders", storage, nil, cfg)
	p.SetHWM(3)
	storage.On("FlushCommittedData", uint64(3)).Once()
	p.FlushOnAck()
	storage.AssertNotCalled(t, "Flush")
	storage.AssertExpectations(t)
}
