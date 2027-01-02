//go:build linux

package disk

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func residentFixtureBytes(t *testing.T, file *os.File, size int) int {
	t.Helper()
	// #nosec G115 -- the OS descriptor is an int; the fixture is a small file.
	mapping, err := unix.Mmap(int(file.Fd()), 0, size, unix.PROT_NONE, unix.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, unix.Munmap(mapping)) }()
	pages := make([]byte, (size+os.Getpagesize()-1)/os.Getpagesize())
	// mincore observes only this synthetic fixture; PROT_NONE avoids touching it.
	_, _, callErr := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&mapping[0])), uintptr(size), uintptr(unsafe.Pointer(&pages[0])))
	runtime.KeepAlive(mapping)
	runtime.KeepAlive(pages)
	require.Zero(t, callErr)
	resident := 0
	for _, page := range pages {
		if page&1 != 0 {
			resident += os.Getpagesize()
		}
	}
	return resident
}

func TestMaintenanceCacheReleasesOnlyColdCompletedPages(t *testing.T) {
	const size, chunk = 32 << 20, 1 << 20
	path := filepath.Join(t.TempDir(), "synthetic-cold-segment")
	file, err := os.Create(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	var fs unix.Statfs_t
	require.NoError(t, unix.Fstatfs(int(file.Fd()), &fs))
	if fs.Type == unix.TMPFS_MAGIC || fs.Type == unix.RAMFS_MAGIC {
		t.Skip("page-cache measurement requires a disk-backed filesystem")
	}
	data := make([]byte, chunk)
	for i := range data {
		data[i] = byte(i % 251)
	}
	for range size / chunk {
		_, err = file.Write(data)
		require.NoError(t, err)
	}
	require.NoError(t, file.Sync())
	if err := unix.Fadvise(int(file.Fd()), 0, size, unix.FADV_DONTNEED); err != nil {
		t.Skipf("filesystem does not support cache advice: %v", err)
	}
	cache := newSegmentReaderCache(8)
	foreground, err := cache.acquire(0, path)
	require.NoError(t, err)
	start := time.Now()
	for offset := 0; offset < size; offset += chunk {
		_, err = foreground.Reader().ReadAt(data, int64(offset))
		require.NoError(t, err)
	}
	baselineTime := time.Since(start)
	require.NoError(t, foreground.Close())
	baselineResident := residentFixtureBytes(t, file, size)
	// A foreground mapping, even idle, prevents the maintenance discard hint.
	hot, err := openMaintenanceSegment(path, size, cache, 0)
	require.NoError(t, err)
	_, err = hot.ReadAt(data, 0)
	require.NoError(t, err)
	require.NoError(t, hot.Close())
	require.Equal(t, baselineResident, residentFixtureBytes(t, file, size))
	require.NoError(t, cache.close())
	require.NoError(t, unix.Fadvise(int(file.Fd()), 0, size, unix.FADV_DONTNEED))
	cache = newSegmentReaderCache(8)
	defer func() { require.NoError(t, cache.close()) }()
	start = time.Now()
	for offset := 0; offset < size; offset += chunk {
		reader, err := openMaintenanceSegment(path, size, cache, 0)
		require.NoError(t, err)
		n, readErr := reader.ReadAt(data, int64(offset))
		require.NoError(t, readErr)
		require.Equal(t, chunk, n)
		require.NoError(t, reader.Close())
	}
	maintenanceTime := time.Since(start)
	maintenanceResident := residentFixtureBytes(t, file, size)
	require.GreaterOrEqual(t, baselineResident, size*9/10)
	require.Less(t, maintenanceResident, chunk, "completed cold pages must not accumulate through the scan")
	t.Logf("synthetic_bytes=%d mmap_resident_bytes=%d maintenance_resident_bytes=%d mmap_ms=%.3f maintenance_ms=%.3f", size, baselineResident, maintenanceResident, float64(baselineTime.Microseconds())/1000, float64(maintenanceTime.Microseconds())/1000)
}
