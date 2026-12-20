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

func TestPeriodicIndexSyncReusesOnlyUnchangedIndex(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskFlushIntervalMS = 600_000
	cfg.DiskMinFreeBytes = 1
	cfg.DiskMinFreePercent = 0.1
	cfg.IndexIntervalBytes = 1
	d, err := NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close()) })

	var proof periodicIndexSync
	var calls int
	syncIndex := func(syncFile func(*os.File) error) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.ioMu.Lock()
		defer d.ioMu.Unlock()
		return d.syncCurrentIndexLocked(&proof, func(file *os.File) error {
			calls++
			return syncFile(file)
		})
	}
	tick := func(want int) {
		t.Helper()
		before := calls
		require.NoError(t, syncIndex((*os.File).Sync))
		require.Equal(t, want, calls-before)
	}
	batch := func(offset uint64) []types.DiskMessage {
		return []types.DiskMessage{{Topic: "orders", Offset: offset, Payload: "record"}}
	}

	tick(1)
	for i := 0; i < 5; i++ {
		tick(0)
	}
	// The first log record starts at byte zero and does not append an index entry.
	require.NoError(t, d.WriteBatch(batch(0)))
	tick(0)
	require.NoError(t, d.WriteBatch(batch(1)))
	tick(1)
	tick(0)

	require.NoError(t, d.CloseIndexFiles())
	tick(0)
	require.Zero(t, proof)
	require.NoError(t, d.OpenIndexFiles())
	tick(1)
	tick(0)

	// Even a replacement with the same logical tail must sync the new index.
	require.NoError(t, d.TruncateTo(1))
	require.NoError(t, d.WriteBatch(batch(1)))
	tick(1)
	tick(0)

	require.NoError(t, d.RollSegmentAt(2))
	tick(1)
	tick(0)
	require.NoError(t, d.WriteBatch(batch(2)))
	tick(0)
	require.NoError(t, d.WriteBatch(batch(3)))

	before := calls
	failure := errors.New("injected index sync failure")
	err = syncIndex(func(*os.File) error { return failure })
	require.ErrorIs(t, err, failure)
	require.Equal(t, before+1, calls)
	require.Zero(t, proof)
	// The periodic caller marks a sync failure terminal. A later successful
	// syscall may not turn an unavailable handler into a reusable proof.
	require.ErrorIs(t, d.markWriteUnavailable(err), failure)
	tick(1)
	tick(1)
	require.Zero(t, proof)
}

func TestBackgroundLineageReusesCurrentDataSync(t *testing.T) {
	d, _ := newLineageHandler(t)
	_ = lineageTail(t, d, 0)
	d.lineageMu.Lock()
	defer d.lineageMu.Unlock()

	var calls atomic.Int64
	var fail atomic.Bool
	d.ioMu.Lock()
	d.syncFileFn = func(file *os.File) error {
		calls.Add(1)
		if fail.Load() {
			return errors.New("injected lineage sync failure")
		}
		return file.Sync()
	}
	d.ioMu.Unlock()

	capture := func(background bool, wantTail uint64, wantSyncs int64) {
		t.Helper()
		before := calls.Load()
		_, tail, err := d.lineageSnapshot(context.Background(), background)
		require.NoError(t, err)
		require.Equal(t, wantTail, tail)
		require.Equal(t, wantSyncs, calls.Load()-before)
	}
	batch := func(offset uint64) []types.DiskMessage {
		return []types.DiskMessage{{Topic: "orders", Offset: offset, Payload: "record"}}
	}

	// The explicit proof above supplied the same file-and-tail durability
	// witness before the background builder was published. Reuse it here;
	// a later explicit proof must still perform its own sync.
	capture(true, 0, 0)
	for i := 0; i < 5; i++ {
		capture(true, 0, 0)
	}
	capture(false, 0, 1)

	require.NoError(t, d.WriteBatch(batch(0)))
	capture(true, 1, 1)
	capture(true, 1, 0)

	before := calls.Load()
	require.NoError(t, d.WriteBatchSync(batch(1)))
	require.Equal(t, before+1, calls.Load())
	capture(true, 2, 0)

	// A new active file needs its own sync even with the same written tail.
	require.NoError(t, d.RollSegmentAt(2))
	capture(true, 2, 1)
	capture(true, 2, 0)

	require.NoError(t, d.WriteBatch(batch(2)))
	fail.Store(true)
	before = calls.Load()
	_, _, err := d.lineageSnapshot(context.Background(), true)
	require.ErrorContains(t, err, "injected lineage sync failure")
	require.Equal(t, before+1, calls.Load())
	require.Error(t, d.writeAvailabilityError())
	_, _, err = d.lineageSnapshot(context.Background(), true)
	require.Error(t, err)
	require.Equal(t, before+1, calls.Load())
}
