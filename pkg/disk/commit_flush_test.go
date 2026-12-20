package disk

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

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

func TestPeriodicSyncReusesCleanDataAndStillFlushesDirtySuffix(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 50
	cfg.DiskMinFreePercent = 0
	handler, err := NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handler.Close()) })
	var syncs atomic.Int64
	handler.ioMu.Lock()
	handler.syncFileFn = func(file *os.File) error {
		syncs.Add(1)
		return file.Sync()
	}
	handler.ioMu.Unlock()
	batch := func(offset uint64) []types.DiskMessage {
		return []types.DiskMessage{{Topic: "orders", Offset: offset, Payload: "record"}}
	}
	notified := make(chan uint64, 16)
	handler.SetOnSync(func(end uint64) {
		select {
		case notified <- end:
		default:
		}
	})
	waitTicks := func(end uint64) {
		t.Helper()
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		for count := 0; count < 2; {
			select {
			case got := <-notified:
				if got == end {
					count++
				}
			case <-timer.C:
				t.Fatalf("periodic sync did not notify offset %d", end)
			}
		}
	}
	require.NoError(t, handler.WriteBatchSync(batch(0)))
	before := syncs.Load()
	waitTicks(1)
	require.Equal(t, before, syncs.Load(), "clean data must not be synced every tick")
	require.NoError(t, handler.WriteBatch(batch(1)))
	waitTicks(2)
	require.Equal(t, before+1, syncs.Load(), "a new dirty suffix must be synced once")
}

func TestPeriodicIndexSyncReusesExactIndexFile(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 50
	cfg.DiskMinFreePercent = 0
	cfg.IndexIntervalBytes = 1
	handler, err := NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handler.Close()) })
	var syncs atomic.Int64
	handler.ioMu.Lock()
	handler.syncIndexFileFn = func(file *os.File) error {
		syncs.Add(1)
		return file.Sync()
	}
	handler.ioMu.Unlock()
	notified := make(chan uint64, 16)
	handler.SetOnSync(func(end uint64) {
		select {
		case notified <- end:
		default:
		}
	})
	waitTicks := func(end uint64) {
		t.Helper()
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		for count := 0; count < 3; {
			select {
			case got := <-notified:
				if got == end {
					count++
				}
			case <-timer.C:
				t.Fatalf("periodic sync did not notify offset %d", end)
			}
		}
	}
	waitTicks(0)
	before := syncs.Load()
	waitTicks(0)
	require.Equal(t, before, syncs.Load(), "unchanged index must not be synced on every tick")
	batch := []types.DiskMessage{
		{Topic: "orders", Offset: 0, Payload: "first"},
		{Topic: "orders", Offset: 1, Payload: "indexed"},
	}
	require.NoError(t, handler.WriteBatchSync(batch))
	waitTicks(2)
	require.Equal(t, before+1, syncs.Load(), "a changed index needs a new sync")
	require.NoError(t, handler.RollSegmentAt(2))
	require.Eventually(t, func() bool { return syncs.Load() == before+2 }, 3*time.Second, 10*time.Millisecond)
	waitTicks(2)
	require.Equal(t, before+2, syncs.Load(), "a new index file needs its own sync")
}

func TestCommittedFlushDoesNotWaitForDurabilityProofLock(t *testing.T) {
	handler, _ := newLineageHandler(t)
	require.NoError(t, handler.WriteBatchSync([]types.DiskMessage{{Topic: "orders", Offset: 0, Payload: "committed"}}))
	var syncs atomic.Int64
	handler.ioMu.Lock()
	handler.syncFileFn = func(file *os.File) error {
		syncs.Add(1)
		return file.Sync()
	}
	handler.ioMu.Unlock()

	handler.mu.Lock()
	done := make(chan struct{})
	go func() {
		handler.FlushCommittedData(1)
		close(done)
	}()
	completed := false
	select {
	case <-done:
		completed = true
	case <-time.After(time.Second):
	}
	handler.mu.Unlock()
	<-done
	require.True(t, completed, "a busy proof lock must fall back to the ordinary data sync")
	require.Equal(t, int64(1), syncs.Load())
}

func TestIndexSyncDoesNotCacheFailure(t *testing.T) {
	handler, _ := newLineageHandler(t)
	handler.mu.Lock()
	handler.ioMu.Lock()
	defer handler.mu.Unlock()
	defer handler.ioMu.Unlock()
	attempts := 0
	handler.syncIndexFileFn = func(file *os.File) error {
		attempts++
		if attempts == 1 {
			return errors.New("injected index sync failure")
		}
		return file.Sync()
	}
	require.ErrorContains(t, handler.syncCurrentIndexLocked(), "injected index sync failure")
	require.NoError(t, handler.syncCurrentIndexLocked())
	require.NoError(t, handler.syncCurrentIndexLocked())
	require.Equal(t, 2, attempts, "only a successful index sync may be reused")
}
