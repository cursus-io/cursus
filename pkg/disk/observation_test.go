package disk

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/observation"
	"github.com/stretchr/testify/require"
)

func TestRuntimeObservationDistinguishesLowHeadroomFromQueryFailure(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 100, 0
	dm := NewDiskManager(cfg)
	free := uint64(50)
	var queryErr error
	dm.headroom.query = func(string) (uint64, uint64, error) { return free, 1000, queryErr }

	// Known low capacity still blocks readiness and admission, but is observable.
	require.ErrorIs(t, dm.Ready(), errInsufficientHeadroom)
	_, err := dm.headroom.reserve(1, false)
	require.ErrorIs(t, err, errInsufficientHeadroom)
	snapshot := dm.RuntimeSnapshot()
	require.Zero(t, snapshot.StatFailures)
	require.EqualValues(t, 50, snapshot.FilesystemFreeBytes)
	require.EqualValues(t, 1000, snapshot.FilesystemTotalBytes)
	require.False(t, snapshot.FilesystemHeadroomOK)

	// Failed queries cannot certify capacity, even if the query returns values.
	queryErr = errors.New("statfs unavailable")
	require.ErrorIs(t, dm.Ready(), queryErr)
	require.Equal(t, 1, dm.RuntimeSnapshot().StatFailures)

	// Recovery restores both admission and measured healthy capacity.
	queryErr, free = nil, 500
	require.NoError(t, dm.Ready())
	_, err = dm.headroom.reserve(1, false)
	require.NoError(t, err)
	snapshot = dm.RuntimeSnapshot()
	require.Zero(t, snapshot.StatFailures)
	require.True(t, snapshot.FilesystemHeadroomOK)
	require.EqualValues(t, 500, snapshot.FilesystemFreeBytes)
}

func TestRuntimeObservationRejectsMissingSegmentMeasurements(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	dm := NewDiskManager(cfg)
	dm.handlers["missing"] = &DiskHandler{BaseName: filepath.Join(cfg.LogDir, "missing")}
	calls := 0
	snapshot := dm.runtimeSnapshot(func(path string) (os.FileInfo, error) {
		calls++
		return os.Stat(path)
	})
	require.Equal(t, 2, snapshot.StatFailures, "missing log and index must invalidate partial byte accounting")
	require.Equal(t, 4, calls, "persistent absence permits only one extra pass")
	var unavailable *DiskManager
	require.Positive(t, unavailable.RuntimeSnapshot().StatFailures)
}

func TestRuntimeObservationReusesSealedSizesAndAuditsMissingFiles(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	dm := NewDiskManager(cfg)
	handler := &DiskHandler{
		BaseName: filepath.Join(cfg.LogDir, "orders"), segments: []uint64{0, 1, 2, 3, 4, 5}, CurrentSegment: 5,
	}
	dm.handlers["orders"] = handler
	for _, base := range handler.segments {
		for _, path := range []string{handler.GetSegmentPath(base), handler.GetIndexPath(base)} {
			require.NoError(t, os.WriteFile(path, []byte("file"), 0o600))
		}
	}
	var paths []string
	sample := func() RuntimeSnapshot {
		paths = nil
		return dm.runtimeSnapshot(func(path string) (os.FileInfo, error) {
			paths = append(paths, path)
			return os.Stat(path)
		})
	}

	cold := sample()
	require.Zero(t, cold.StatFailures)
	require.EqualValues(t, 48, cold.Bytes)
	require.Len(t, paths, 12)

	require.NoError(t, os.WriteFile(handler.GetSegmentPath(5), []byte("longer"), 0o600))
	warm := sample()
	require.Zero(t, warm.StatFailures)
	require.EqualValues(t, 50, warm.Bytes)
	require.Len(t, paths, 4, "active files and one sealed pair")

	for _, path := range []string{handler.GetSegmentPath(6), handler.GetIndexPath(6)} {
		require.NoError(t, os.WriteFile(path, []byte("file"), 0o600))
	}
	handler.mu.Lock()
	handler.segments = append(handler.segments, 6)
	handler.CurrentSegment = 6
	handler.mu.Unlock()
	rotated := sample()
	require.Zero(t, rotated.StatFailures)
	require.EqualValues(t, 58, rotated.Bytes)
	require.Len(t, paths, 6, "active files, newly sealed files and one audited pair")
	require.Contains(t, paths, handler.GetSegmentPath(5))

	// Retention changes the revision under the ordinary mutation locks. Cached
	// measurements from the old revision must not be counted.
	handler.maintenanceMu.Lock()
	handler.mu.Lock()
	err := handler.markAsDeletedLocked(handler.GetSegmentPath(0))
	handler.mu.Unlock()
	handler.maintenanceMu.Unlock()
	require.NoError(t, err)
	afterRetention := sample()
	require.Zero(t, afterRetention.StatFailures)
	require.Equal(t, 6, afterRetention.Segments)
	require.EqualValues(t, 50, afterRetention.Bytes)
	require.Len(t, paths, 12, "retained files are measured under the new revision")

	missing := handler.GetIndexPath(4)
	require.NoError(t, os.Remove(missing))
	var failed RuntimeSnapshot
	for range afterRetention.Segments {
		failed = sample()
		if failed.StatFailures > 0 {
			break
		}
	}
	require.Positive(t, failed.StatFailures, "round-robin checks detect a missing cached file")
	require.Positive(t, sample().StatFailures, "failed files must not retain their cached size")
	require.NoError(t, os.WriteFile(missing, []byte("file"), 0o600))
	recovered := sample()
	require.Zero(t, recovered.StatFailures)
	require.EqualValues(t, afterRetention.Bytes, recovered.Bytes)
}

func TestRuntimeObservationReconcilesConcurrentRetention(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	dm := NewDiskManager(cfg)
	handler := &DiskHandler{BaseName: filepath.Join(cfg.LogDir, "retention"), segments: []uint64{0, 1}, CurrentSegment: 1}
	dm.handlers["retention"] = handler
	for _, base := range handler.segments {
		for _, path := range []string{handler.GetSegmentPath(base), handler.GetIndexPath(base)} {
			require.NoError(t, os.WriteFile(path, []byte("data"), 0o600))
		}
	}
	calls := 0
	snapshot := dm.runtimeSnapshot(func(path string) (os.FileInfo, error) {
		calls++
		if calls == 1 {
			// The observer has copied membership; normal retention now removes
			// the closed segment and updates membership under its usual locks.
			handler.maintenanceMu.Lock()
			handler.mu.Lock()
			err := handler.markAsDeletedLocked(handler.GetSegmentPath(0))
			handler.mu.Unlock()
			handler.maintenanceMu.Unlock()
			require.NoError(t, err)
		}
		return os.Stat(path)
	})
	require.Zero(t, snapshot.StatFailures)
	require.Equal(t, 1, snapshot.Segments)
	require.EqualValues(t, 8, snapshot.Bytes)
	require.Equal(t, 6, calls, "one original pass and one pass over retained membership")
}

func TestRuntimeObservationReconcilesTruncateIndexRecreation(t *testing.T) {
	handler, cfg := newLineageHandler(t)
	appendLineageRecords(t, handler, "one", "two", "three")
	dm := NewDiskManager(cfg)
	dm.handlers["orders"] = handler
	calls := 0
	snapshot := dm.runtimeSnapshot(func(path string) (os.FileInfo, error) {
		calls++
		if calls == 2 {
			require.NoError(t, handler.TruncateTo(1))
			// Simulate stat having observed the temporary index absence inside
			// truncate. Truncate recreates the file before releasing handler.mu.
			return nil, &os.PathError{Op: "stat", Path: path, Err: os.ErrNotExist}
		}
		return os.Stat(path)
	})
	require.Zero(t, snapshot.StatFailures)
	require.Equal(t, 4, calls)
	require.Equal(t, dm.RuntimeSnapshot().Bytes, snapshot.Bytes, "discard pre-truncate byte counts")
	require.EqualValues(t, 1, handler.GetAbsoluteOffset())
}

func TestDiagnosticWorkersBoundFilesystemAndDiskLockWaits(t *testing.T) {
	for _, mode := range []string{"statfs", "headroom_lock", "manager_lock", "fsync_handler_lock"} {
		t.Run(mode, func(t *testing.T) {
			cfg := config.DefaultConfig()
			cfg.LogDir = t.TempDir()
			cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
			dm := NewDiskManager(cfg)
			var unblock func()
			switch mode {
			case "statfs":
				release := make(chan struct{})
				dm.headroom.query = func(string) (uint64, uint64, error) { <-release; return 1024, 2048, nil }
				unblock = func() { close(release) }
			case "headroom_lock":
				dm.headroom.mu.Lock()
				unblock = dm.headroom.mu.Unlock
			case "manager_lock":
				dm.mu.Lock()
				unblock = dm.mu.Unlock
			case "fsync_handler_lock":
				handler := &DiskHandler{done: make(chan struct{})}
				dm.handlers["blocked"] = handler
				handler.mu.Lock()
				unblock = handler.mu.Unlock
			}
			w := observation.New[RuntimeSnapshot](10*time.Millisecond, 30*time.Millisecond, 50*time.Millisecond)
			t.Cleanup(w.Close)
			var calls atomic.Int32
			w.Start(func(context.Context) (RuntimeSnapshot, error) {
				calls.Add(1)
				if mode != "fsync_handler_lock" {
					if err := dm.Ready(); err != nil {
						return RuntimeSnapshot{}, err
					}
				}
				return dm.RuntimeSnapshot(), nil
			})
			require.Eventually(t, func() bool { return w.Snapshot().TimedOut }, time.Second, time.Millisecond)
			until := time.Now().Add(100 * time.Millisecond)
			for time.Now().Before(until) {
				require.False(t, w.Snapshot().Valid())
				time.Sleep(time.Millisecond)
			}
			require.EqualValues(t, 1, calls.Load())
			w.Close() // Must not join the storage lock or OS call.
			unblock()
			select {
			case <-w.Done():
			case <-time.After(time.Second):
				t.Fatal("worker did not exit after storage recovered")
			}
			require.EqualValues(t, 1, calls.Load())
		})
	}
}
