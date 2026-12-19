package controller

import (
	"context"
	"reflect"
	"slices"
	"sort"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/topic"
)

type consumerHistoryIdleSource struct {
	identity   string
	first, end uint64
	visibility topic.ConsumerHistoryVisibility
}

// A no-removal result depends on all metadata sources, not only the target
// partition. Only local sources have cheap complete visibility provenance.
// This process-local snapshot is never a deletion certificate.
type consumerHistoryIdleSnapshot struct {
	authority          coordinator.ConsumerHistoryAuthority
	metadata           []fsm.PartitionMetadata
	transactionHistory bool
	sources            []consumerHistoryIdleSource
}

func (s *consumerHistoryIdleSnapshot) matches(other *consumerHistoryIdleSnapshot) bool {
	return s != nil && other != nil && s.authority == other.authority &&
		s.transactionHistory == other.transactionHistory && reflect.DeepEqual(s.metadata, other.metadata) &&
		slices.Equal(s.sources, other.sources)
}

func (ch *CommandHandler) captureConsumerHistoryIdle(ctx context.Context, plan *consumerRecoveryPlan) *consumerHistoryIdleSnapshot {
	if len(plan.missing) != 0 {
		return nil
	}
	state := ch.Cluster.RaftManager.GetFSM()
	metadata, err := state.ConsumerMetadataRecoverySnapshot()
	if err != nil || !reflect.DeepEqual(metadata, plan.metadata) || ch.consumerHistoryActivationBlock(state) != "" {
		return nil
	}
	authority, err := ch.Coordinator.TryCaptureConsumerHistoryAuthority()
	if err != nil {
		return nil
	}
	snapshot := &consumerHistoryIdleSnapshot{
		authority: authority, metadata: metadata, transactionHistory: state.ConsumerTransactionHistoryEnabled(),
		sources: make([]consumerHistoryIdleSource, len(metadata)),
	}
	err = ch.withConsumerRecoveryPlan(ctx, plan, -1, nil, func(reader *consumerRecoveryReader) error {
		for p, view := range reader.views {
			visibility, ok := view.ConsumerHistoryVisibility()
			if !ok {
				return ErrConsumerRecoveryPending
			}
			identity, err := reader.ConsumerMetadataIndexIdentity(p)
			if err != nil {
				return err
			}
			snapshot.sources[p] = consumerHistoryIdleSource{identity, view.FirstOffset(), reader.ends[p], visibility}
		}
		return nil
	})
	if err != nil {
		return nil
	}
	return snapshot
}

type consumerHistoryCleanRange struct{ first, end uint64 }

// Adjacent certified no-op segments coalesce, so an idle partition retains
// only one small range after a complete sweep. The map is discarded whenever
// any certification input changes.
type consumerHistoryIdleCache struct {
	snapshot *consumerHistoryIdleSnapshot
	clean    map[int][]consumerHistoryCleanRange
}

func (c *consumerHistoryIdleCache) resetFor(snapshot *consumerHistoryIdleSnapshot) {
	if !c.snapshot.matches(snapshot) {
		c.snapshot = snapshot
		c.clean = nil
	}
}

func (c *consumerHistoryIdleCache) contains(partition int, first, end uint64) bool {
	for _, r := range c.clean[partition] {
		if r.first <= first && end <= r.end {
			return true
		}
	}
	return false
}

func (c *consumerHistoryIdleCache) remember(partition int, first, end uint64) {
	if c.snapshot == nil {
		return
	}
	if c.clean == nil {
		c.clean = make(map[int][]consumerHistoryCleanRange)
	}
	ranges := append(c.clean[partition], consumerHistoryCleanRange{first, end})
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].first < ranges[j].first })
	merged := ranges[:0]
	for _, r := range ranges {
		if n := len(merged); n != 0 && r.first <= merged[n-1].end {
			merged[n-1].end = max(merged[n-1].end, r.end)
		} else {
			merged = append(merged, r)
		}
	}
	c.clean[partition] = merged
}
