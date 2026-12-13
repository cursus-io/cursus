package topic

// PublishSnapshotVersions supplies an optional storage optimization with a
// detached inventory. Storage implementations without snapshot-aware retention
// continue to preserve event history.
func (p *Partition) PublishSnapshotVersions(versions map[string]uint64) {
	if setter, ok := p.dh.(interface{ SetSnapshotVersions(map[string]uint64) }); ok {
		setter.SetSnapshotVersions(versions)
	}
}
