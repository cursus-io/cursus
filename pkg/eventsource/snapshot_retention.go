package eventsource

import (
	"context"
	"errors"
	"fmt"

	"github.com/cursus-io/cursus/pkg/disk"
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
	var failures []error
	for partitionID, p := range t.Partitions {
		if err := p.PublishSnapshotVersions(nil, disk.ContentGeneration{}, nil); err != nil {
			failures = append(failures, fmt.Errorf("clear snapshot retention %s[%d]: %w", name, partitionID, err))
		}
	}
	for partitionID := range t.Partitions {
		if err := h.RefreshSnapshotRetentionPartition(name, partitionID); err != nil {
			failures = append(failures, fmt.Errorf("refresh snapshot retention %s[%d]: %w", name, partitionID, err))
		}
	}
	return errors.Join(failures...)
}

// RefreshSnapshotRetentionPartition verifies one partition after a local save
// or bootstrap, avoiding a full-topic scan on every snapshot publication.
func (h *Handler) RefreshSnapshotRetentionPartition(name string, partitionID int) error {
	if h == nil || h.tm == nil {
		return nil
	}
	t := h.tm.GetTopic(name)
	if t == nil || t.PolicySnapshot().EffectiveSnapshotRetention() != "state" {
		return nil
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return err
	}
	ctx := context.Background()
	return h.refreshSnapshotRetentionPartition(ctx, name, partitionID, p, func(fn func(*topic.SnapshotReadCut) error) error {
		return p.WithSnapshotCertification(ctx, fn)
	})
}

// RefreshReplicaSnapshotRetention uses the receiver's verified catch-up witness
// while ordinary snapshot cuts are still unavailable to a pending replica.
func (h *Handler) RefreshReplicaSnapshotRetention(ctx context.Context, name string, partitionID int, witness *topic.ReplicaCatchupWitness, leader string, epoch int, lifecycle, hwm uint64) error {
	if h == nil || h.tm == nil {
		return nil
	}
	t := h.tm.GetTopic(name)
	if t == nil || t.PolicySnapshot().EffectiveSnapshotRetention() != "state" {
		return nil
	}
	p, err := t.GetPartition(partitionID)
	if err != nil {
		return err
	}
	return h.refreshSnapshotRetentionPartition(ctx, name, partitionID, p, func(fn func(*topic.SnapshotReadCut) error) error {
		return p.WithReplicaSnapshotCertification(ctx, witness, leader, epoch, lifecycle, hwm, fn)
	})
}

func (h *Handler) refreshSnapshotRetentionPartition(ctx context.Context, name string, partitionID int, p *topic.Partition, withCut func(func(*topic.SnapshotReadCut) error) error) error {
	if err := p.PublishSnapshotVersions(nil, disk.ContentGeneration{}, nil); err != nil {
		return err
	}
	return withCut(func(cut *topic.SnapshotReadCut) error {
		ss, err := h.getSnapshotWithView(name, partitionID, cut.View())
		if err != nil {
			return err
		}
		versions, verifiedInfo, err := ss.VerifiedVersions()
		if err != nil {
			return err
		}
		if len(versions) == 0 {
			return p.PublishSnapshotVersions(nil, disk.ContentGeneration{}, nil)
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
		return p.PublishSnapshotVersions(versions, cut.ContentGeneration(), verifiedInfo)
	})
}
