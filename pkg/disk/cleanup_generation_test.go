package disk

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestCleanupGenerationSurvivesRestartAndFencesRewrite(t *testing.T) {
	cfg := compactionTestConfig(t)
	d, err := NewDiskHandler(cfg, "metadata", 0)
	require.NoError(t, err)
	_, err = d.AppendMessageSync("metadata", 0, &types.Message{Payload: "a"})
	require.NoError(t, err)
	first, err := d.CleanupGeneration()
	require.NoError(t, err)
	_, err = d.AppendMessageSync("metadata", 0, &types.Message{Payload: "b"})
	require.NoError(t, err)
	second, err := d.CleanupGeneration()
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.NoError(t, d.Close())
	d, err = NewDiskHandler(cfg, "metadata", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	second, err = d.CleanupGeneration()
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.NoError(t, d.TruncateTo(1))
	third, err := d.CleanupGeneration()
	require.NoError(t, err)
	require.NotEqual(t, first, third)
}

func TestCleanupGenerationFailurePreventsTruncation(t *testing.T) {
	d, err := NewDiskHandler(compactionTestConfig(t), "metadata", 0)
	require.NoError(t, err)
	defer func() { _ = d.Close() }()
	for range 2 {
		_, err = d.AppendMessageSync("metadata", 0, &types.Message{Payload: "x"})
		require.NoError(t, err)
	}
	_, err = d.CleanupGeneration()
	require.NoError(t, err)
	path := d.BaseName + ".cleanup-generation"
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Mkdir(path, 0o700))
	require.Error(t, d.TruncateTo(1))
	info, err := os.Stat(d.GetSegmentPath(0))
	require.NoError(t, err)
	_, next, partial, err := scanSegmentTail(d.GetSegmentPath(0), 0, 0)
	require.NoError(t, err)
	require.False(t, partial)
	require.Equal(t, uint64(2), next)
	require.Positive(t, info.Size())
}

func TestCleanupCheckpointReusesOnlyDurablySyncedCurrentContent(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 600_000
	cfg.DiskMinFreePercent = 0
	cfg.SegmentRollTimeMS = 0
	handler, err := NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = handler.Close() })
	var syncs atomic.Int64
	var fail atomic.Bool
	handler.ioMu.Lock()
	handler.syncFileFn = func(file *os.File) error {
		syncs.Add(1)
		if fail.Load() {
			return errors.New("injected checkpoint fsync failure")
		}
		return file.Sync()
	}
	handler.ioMu.Unlock()
	batch := func(offset uint64) []types.DiskMessage {
		return []types.DiskMessage{{Topic: config.ConsumerOffsetsTopicName, Offset: offset, Payload: "record"}}
	}
	check := func(want int64) {
		t.Helper()
		before := syncs.Load()
		require.NoError(t, handler.SyncCleanupCheckpointContext(context.Background()))
		require.Equal(t, want, syncs.Load()-before)
	}
	require.NoError(t, handler.WriteBatchSync(batch(0)))
	check(0)
	require.NoError(t, handler.WriteBatch(batch(1)))
	check(1)
	check(0)
	require.NoError(t, handler.TruncateTo(1))
	check(1)
	require.NoError(t, handler.WriteDirect(config.ConsumerOffsetsTopicName, 0, types.Message{Offset: 1, Payload: "replacement"}))
	check(0)
	require.NoError(t, handler.WriteBatch(batch(2)))
	fail.Store(true)
	require.ErrorContains(t, handler.SyncCleanupCheckpointContext(context.Background()), "injected checkpoint fsync failure")
	fail.Store(false)
	require.Error(t, handler.SyncCleanupCheckpointContext(context.Background()), "no proof may survive a failed sync")
}
