//go:build linux

package disk

import (
	"os"

	"golang.org/x/sys/unix"
)

const maintenanceCacheAdviceEnabled = true

func adviseMaintenanceRead(file *os.File) {
	// Advice is best effort; unsupported filesystems keep ordinary read behavior.
	// #nosec G115 -- an OS descriptor is representable by the syscall's int.
	fd := int(file.Fd())
	_ = unix.Fadvise(fd, 0, 0, unix.FADV_NOREUSE)
	_ = unix.Fadvise(fd, 0, 0, unix.FADV_RANDOM)
}

func adviseMaintenanceRelease(file *os.File, first, end int64) {
	page := int64(os.Getpagesize())
	// Preserve partially read boundary pages. Never use size zero: on Linux it
	// means the whole remaining file rather than an empty discard range.
	start := first
	if remainder := start % page; remainder != 0 {
		start += page - remainder
	}
	stop := end - end%page
	if stop <= start {
		return
	}
	// No fsync or data mutation: dirty pages remain the kernel's responsibility.
	// #nosec G115 -- an OS descriptor is representable by the syscall's int.
	_ = unix.Fadvise(int(file.Fd()), start, stop-start, unix.FADV_DONTNEED)
}
