package eventsource

import (
	"context"
	"fmt"

	"github.com/cursus-io/cursus/pkg/topic"
)

// RefreshSnapshotRetention publishes only local, validated snapshot versions.
// A failed refresh leaves retention fail-closed; it never changes a snapshot.
func (h *Handler) RefreshSnapshotRetention(name string) error {
	if h == nil || h.tm == nil {
		return nil
	}
	t := h.tm.GetTopic(name)
	if t == nil || t.PolicySnapshot().EffectiveSnapshotRetention() != "state" {
		return nil
	}
	for partitionID, p := range t.Partitions {
		p.PublishSnapshotVersions(nil)
		ctx := context.Background()
		err := p.WithSnapshotCertification(ctx, func(cut *topic.SnapshotReadCut) error {
			ss, err := h.getSnapshotWithView(name, partitionID, cut.View())
			if err != nil {
				return err
			}
			versions, err := ss.VerifiedVersions()
			if err != nil {
				return err
			}
			if len(versions) == 0 {
				p.PublishSnapshotVersions(nil)
				return nil
			}
			proof, err := h.certifySnapshotIndex(ctx, name, partitionID, cut)
			if err != nil {
				return err
			}
			for key, version := range versions {
				current, err := proof.idx.VersionBefore(key, cut.LastStableOffset())
				if err != nil {
					return err
				}
				if version > current {
					return fmt.Errorf("snapshot version exceeds committed stream key=%q version=%d current=%d", key, version, current)
				}
			}
			p.PublishSnapshotVersions(versions)
			return nil
		})
		if err != nil {
			return fmt.Errorf("refresh snapshot retention %s[%d]: %w", name, partitionID, err)
		}
	}
	return nil
}
