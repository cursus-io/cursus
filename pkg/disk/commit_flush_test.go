package disk

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestFlushCommittedDataReusesOnlyCurrentSyncedBatch(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 600_000
	cfg.DiskMinFreePercent = 1
	handler, err := NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handler.Close()) })

	var syncs atomic.Int64
	var fail atomic.Bool
	handler.ioMu.Lock()
	handler.syncFileFn = func(file *os.File) error {
		syncs.Add(1)
		if fail.Load() {
			return errors.New("injected fsync error")
		}
		return file.Sync()
	}
	handler.ioMu.Unlock()

	appendBatch := func(offset uint64, payload string) []types.DiskMessage {
		return []types.DiskMessage{{Topic: "orders", Offset: offset, Payload: payload}}
	}
	expectSyncs := func(want int64, flush func()) {
		t.Helper()
		before := syncs.Load()
		flush()
		require.Equal(t, want, syncs.Load()-before)
	}

	require.NoError(t, handler.WriteBatchSync(appendBatch(0, "synced")))
	expectSyncs(0, func() { handler.FlushCommittedData(1) })
	expectSyncs(1, handler.Flush)

	require.NoError(t, handler.WriteBatch(appendBatch(1, "dirty suffix")))
	expectSyncs(1, func() { handler.FlushCommittedData(1) })
	require.NoError(t, handler.WriteBatchSync(appendBatch(2, "before rollback")))
	expectSyncs(0, func() { handler.FlushCommittedData(3) })

	require.NoError(t, handler.TruncateTo(2))
	require.NoError(t, handler.WriteBatch(appendBatch(2, "replacement")))
	expectSyncs(1, func() { handler.FlushCommittedData(3) })

	fail.Store(true)
	require.ErrorContains(t, handler.WriteBatchSync(appendBatch(3, "failed sync")), "injected fsync error")
	fail.Store(false)
	expectSyncs(1, func() { handler.FlushCommittedData(3) })
}
