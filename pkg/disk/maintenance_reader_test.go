package disk

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestSegmentReaderCacheTracksUncachedForegroundFallback(t *testing.T) {
	cache := newSegmentReaderCache(1)
	defer func() { require.NoError(t, cache.close()) }()
	path := filepath.Join(t.TempDir(), "segment")
	require.NoError(t, os.WriteFile(path, []byte("record"), 0o600))
	held, err := cache.acquire(1, path)
	require.NoError(t, err)
	fallback, err := cache.acquire(2, path)
	require.NoError(t, err)
	require.Equal(t, 1, cache.active[2])
	require.NoError(t, held.Close())
	cached, err := cache.acquire(2, path)
	require.NoError(t, err)
	require.Equal(t, 2, cache.active[2])
	require.NoError(t, fallback.Close())
	require.Equal(t, 1, cache.active[2])
	require.NotNil(t, cache.entries[2], "closing an uncached lease must not delete a newer cached lease")
	require.NoError(t, cached.Close())
	require.Empty(t, cache.active)
}

func TestMaintenanceReadPreservesRecordsAndForegroundCache(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir, cfg.DiskMinFreePercent = t.TempDir(), 0
	h, err := NewDiskHandler(cfg, "orders", 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	_, err = h.AppendMessageSync("orders", 0, &types.Message{Payload: strings.Repeat("x", 2<<20)})
	require.NoError(t, err)
	h.mu.Lock()
	h.ioMu.Lock()
	err = h.rotateSegment(h.GetAbsoluteOffset())
	h.ioMu.Unlock()
	h.mu.Unlock()
	require.NoError(t, err)
	_, err = h.AppendMessageSync("orders", 0, &types.Message{Payload: "active tail"})
	require.NoError(t, err)
	page, _, err := h.ReadMessagesForMaintenance(0, 2, 1<<20, true)
	require.NoError(t, err)
	require.Equal(t, 1, len(page), "a single oversized record must remain readable")
	if maintenanceCacheAdviceEnabled {
		require.Zero(t, h.segmentReaders.stats().Entries, "a cold scan must not populate the foreground cache")
	}
	foreground, _, err := h.ReadMessagesBounded(0, 2, 1<<20, true)
	require.NoError(t, err)
	require.Equal(t, foreground, page)
	require.Equal(t, 1, h.segmentReaders.stats().Entries)
	page, _, err = h.ReadMessagesForMaintenance(0, 2, 1<<20, true)
	require.NoError(t, err)
	require.Equal(t, foreground, page)
	require.Equal(t, 1, h.segmentReaders.stats().Entries, "a hot mapping must be preserved")
	page, _, err = h.ReadMessagesForMaintenance(0, 2, 1<<20, false)
	require.NoError(t, err)
	require.Empty(t, page)
	page, _, err = h.ReadMessagesForMaintenance(1, 2, 1<<20, true)
	require.NoError(t, err)
	require.Equal(t, "active tail", page[0].Payload)
}

func TestMaintenanceReaderRetiresOnlyOldIdleMappings(t *testing.T) {
	cache := newSegmentReaderCache(1)
	defer func() { require.NoError(t, cache.close()) }()
	path := filepath.Join(t.TempDir(), "segment")
	require.NoError(t, os.WriteFile(path, []byte("record"), 0o600))
	lease, err := cache.acquire(0, path)
	require.NoError(t, err)
	cache.mu.Lock()
	cache.entries[0].lastRead = time.Now().Add(-time.Hour)
	released := cache.releaseIdleForMaintenanceLocked(0, time.Now())
	cache.mu.Unlock()
	require.False(t, released, "an old but active reader is protected")
	require.NoError(t, lease.Close())
	cache.mu.Lock()
	released = cache.releaseIdleForMaintenanceLocked(0, time.Now())
	cache.mu.Unlock()
	require.False(t, released, "a completed foreground read renews protection")
	cache.mu.Lock()
	cache.entries[0].lastRead = time.Now().Add(-maintenanceHotReaderGrace - time.Second)
	released = cache.releaseIdleForMaintenanceLocked(0, time.Now())
	remaining := len(cache.entries)
	cache.mu.Unlock()
	require.True(t, released)
	require.Zero(t, remaining)
	lease, err = cache.acquire(0, path)
	require.NoError(t, err)
	data := make([]byte, 6)
	_, err = lease.Reader().ReadAt(data, 0)
	require.NoError(t, err)
	require.Equal(t, "record", string(data), "retiring a mapping never changes file contents")
	require.NoError(t, lease.Close())
}
