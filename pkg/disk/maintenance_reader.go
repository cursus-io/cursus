package disk

import (
	"fmt"
	"math"
	"os"
	"sync"
	"time"
)

type segmentReadAt interface {
	ReadAt([]byte, int64) (int, error)
	Len() int
}

type segmentReadLease interface {
	Reader() segmentReadAt
	Close() error
}

const maintenanceHotReaderGrace = 30 * time.Second

// Caller holds the cache mutex. Startup replay must not protect its old idle
// mappings forever; active/recent foreground readers still take priority.
func (c *segmentReaderCache) releaseIdleForMaintenanceLocked(base uint64, now time.Time) bool {
	if c.closed || c.active[base] != 0 {
		return false
	}
	if entry := c.entries[base]; entry != nil {
		if entry.refs != 0 || now.Sub(entry.lastRead) < maintenanceHotReaderGrace {
			return false
		}
		if err := entry.reader.Close(); err != nil {
			return false
		}
		delete(c.entries, base)
		c.evictions++
	}
	return true
}

// Maintenance uses its own descriptor and never populates the foreground mmap
// cache. Only completed clean pages of closed, cold segments are discard hints.
// The ordinary replacement/read locks still protect the exact same decoder.
type maintenanceSegmentReader struct {
	file       *os.File
	cache      *segmentReaderCache
	base       uint64
	size       int
	first, end int64
	mu         sync.Mutex
	closed     bool
	closeErr   error
}

func openMaintenanceSegment(path string, size int64, cache *segmentReaderCache, base uint64) (*maintenanceSegmentReader, error) {
	if size < 0 || size > math.MaxInt {
		return nil, fmt.Errorf("maintenance segment exceeds addressable size")
	}
	f, err := os.Open(path) // #nosec G304 -- caller owns and fences the segment path.
	if err != nil {
		return nil, err
	}
	adviseMaintenanceRead(f)
	return &maintenanceSegmentReader{file: f, size: int(size), cache: cache, base: base, first: size}, nil
}

func (r *maintenanceSegmentReader) Reader() segmentReadAt { return r }
func (r *maintenanceSegmentReader) Len() int              { return r.size }

func (r *maintenanceSegmentReader) ReadAt(p []byte, offset int64) (int, error) {
	n, err := r.file.ReadAt(p, offset)
	if n > 0 {
		r.first = min(r.first, offset)
		r.end = max(r.end, offset+int64(n))
	}
	return n, err
}

func (r *maintenanceSegmentReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return r.closeErr
	}
	r.closed = true
	if r.cache != nil && r.end > r.first {
		// Serialize the hint with foreground acquisition, including uncached
		// fallback leases. Recent idle foreground mappings are also hot.
		r.cache.mu.Lock()
		if r.cache.releaseIdleForMaintenanceLocked(r.base, time.Now()) {
			adviseMaintenanceRelease(r.file, r.first, r.end)
		}
		r.cache.mu.Unlock()
	}
	r.closeErr = r.file.Close()
	return r.closeErr
}
