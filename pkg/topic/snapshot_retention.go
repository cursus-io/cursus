package topic

import (
	"os"

	"github.com/cursus-io/cursus/pkg/disk"
)

// SetSnapshotRetentionHook schedules local certification after an authoritative
// topic definition enables state retention on this broker.
func (tm *TopicManager) SetSnapshotRetentionHook(hook func(string)) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.snapshotRetentionHook = hook
}

// PublishSnapshotVersions supplies an optional storage optimization with a
// detached inventory. Storage implementations without snapshot-aware retention
// continue to preserve event history.
func (p *Partition) PublishSnapshotVersions(versions map[string]uint64, generation disk.ContentGeneration, verifiedInfo os.FileInfo) error {
	if setter, ok := p.dh.(interface {
		SetSnapshotVersions(map[string]uint64, disk.ContentGeneration, os.FileInfo) error
	}); ok {
		return setter.SetSnapshotVersions(versions, generation, verifiedInfo)
	}
	return nil
}
