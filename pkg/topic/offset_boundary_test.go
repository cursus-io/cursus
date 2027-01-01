package topic

import (
	"errors"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestOffsetBoundaryFenceDuringStorageRead(t *testing.T) {
	storage := new(MockStorageHandler)
	storage.On("GetLatestOffset").Return(uint64(1)).Once()
	p := NewPartition(0, "events", storage, nil, config.DefaultConfig())
	t.Cleanup(p.Close)
	cause := errors.New("reconciliation started during lookup")
	storage.On("GetFlushedOffset").Return(uint64(1)).Run(func(mock.Arguments) {
		p.MarkReconciliationPending(cause)
	}).Once()
	r, err := p.ReadOffsetRange()
	require.ErrorIs(t, err, cause)
	require.Empty(t, r)

	// A retry while still fenced must fail before consulting storage again.
	r, err = p.ReadOffsetRange()
	require.ErrorIs(t, err, cause)
	require.Empty(t, r)
}

func TestOffsetBoundarySnapshotReplayDuringStorageRead(t *testing.T) {
	storage := new(MockStorageHandler)
	storage.On("GetLatestOffset").Return(uint64(3)).Once()
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	p := NewPartition(0, "orders", storage, nil, cfg)
	t.Cleanup(p.Close)
	require.NoError(t, p.ApplyReplicaHWM(3))
	storage.On("GetFlushedOffset").Return(uint64(3)).Run(func(mock.Arguments) {
		require.NoError(t, p.ReconcileSnapshotHWM(1))
	}).Once()

	r, err := p.ReadOffsetRange()
	require.ErrorIs(t, err, types.ErrCommittedHWMUnavailable)
	require.Empty(t, r)
	require.Equal(t, uint64(3), p.RecoveryCommittedHWMFloor())

	require.NoError(t, p.FinalizeSnapshotRecovery(3))
	storage.On("GetFlushedOffset").Return(uint64(3)).Once()
	r, err = p.ReadOffsetRange()
	require.NoError(t, err)
	require.Equal(t, PartitionOffsetRange{Latest: 3, LEO: 3, HWM: 3}, r)
}

func TestOffsetBoundaryRuntimeSkipsUnknownOrExclusivelyHeldReplica(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	p := NewPartition(0, "events", &visibilityBenchmarkStorage{}, nil, cfg)
	t.Cleanup(p.Close)
	require.True(t, p.runtimeSnapshot("events").RangeUnavailable)
	require.NoError(t, p.ApplyReplicaHWM(0))
	require.False(t, p.runtimeSnapshot("events").RangeUnavailable)
	p.visibilityMu.Lock()
	defer p.visibilityMu.Unlock()
	require.True(t, p.runtimeSnapshot("events").RangeUnavailable)
}

func TestOffsetBoundarySnapshotReplay(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	p := NewPartition(0, "orders", &visibilityBenchmarkStorage{messages: make([]types.Message, 3)}, nil, cfg)
	t.Cleanup(p.Close)
	require.NoError(t, p.ApplyReplicaHWM(3))
	// The local log already contains the later Raft commits. The older
	// snapshot cut cannot be used as a live latest-offset reset point.
	require.NoError(t, p.ReconcileSnapshotHWM(1))
	require.True(t, p.SnapshotRecoveryPending())
	require.Equal(t, uint64(3), p.RecoveryCommittedHWMFloor())
	_, err := p.ReadOffsetRange()
	require.ErrorIs(t, err, types.ErrCommittedHWMUnavailable)
	require.True(t, p.runtimeSnapshot("orders").RangeUnavailable)
	require.NoError(t, p.FinalizeSnapshotRecovery(3))
	r, err := p.ReadOffsetRange()
	require.NoError(t, err)
	require.Equal(t, uint64(3), r.Latest)
}

func BenchmarkOffsetBoundaryRead(b *testing.B) {
	p := NewPartition(0, "events", &visibilityBenchmarkStorage{messages: make([]types.Message, 10)}, nil, config.DefaultConfig())
	b.Cleanup(p.Close)
	p.SetHWM(10)
	b.ReportAllocs()
	for b.Loop() {
		if r, err := p.ReadOffsetRange(); err != nil || r.Latest != 10 {
			b.Fatalf("range=%+v err=%v", r, err)
		}
	}
}
