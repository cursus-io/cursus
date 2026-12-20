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

// A no-removal result depends on the complete source and authority vector.
// Only local sources have cheap complete visibility provenance. This
// process-local snapshot is never a deletion certificate.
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

// Adjacent certified no-op segments coalesce. An append in a different
// partition cannot supersede a physical key, producer witness or transaction
// record in a clean target range. Destructive changes, visibility changes
// and topology/authority changes still discard all clean ranges.
type consumerHistoryIdleCache struct {
	snapshot *consumerHistoryIdleSnapshot
	clean    map[int][]consumerHistoryCleanRange
}

func (c *consumerHistoryIdleCache) resetFor(snapshot *consumerHistoryIdleSnapshot) {
	if c.snapshot.matches(snapshot) {
		return
	}
	if c.snapshot.appendOnly(snapshot) {
		for partition := range c.clean {
			if c.snapshot.sources[partition].end != snapshot.sources[partition].end {
				delete(c.clean, partition)
			}
		}
	} else {
		c.clean = nil
	}
	c.snapshot = snapshot
}

// This relation only postpones a maintenance scan. A new record on another
// partition can make a group span additional sources, restricting an ordered
// sweep; it cannot create a superseded record in the unchanged target.
// Transaction visibility must be identical even when the changed source is
// unrelated. The strict matches check remains mandatory to remember new work.
func (s *consumerHistoryIdleSnapshot) appendOnly(other *consumerHistoryIdleSnapshot) bool {
	if s == nil || other == nil || s.authority != other.authority ||
		s.transactionHistory != other.transactionHistory || len(s.metadata) != len(other.metadata) ||
		len(s.sources) != len(s.metadata) || len(other.sources) != len(other.metadata) {
		return false
	}
	for p, original := range s.sources {
		next := other.sources[p]
		beforeMeta, afterMeta := s.metadata[p], other.metadata[p]
		if beforeMeta.CommittedHWM != original.end || afterMeta.CommittedHWM != next.end ||
			next.end < original.end || original.identity != next.identity ||
			original.first != next.first || original.visibility != next.visibility {
			return false
		}
		beforeMeta.CommittedHWM = afterMeta.CommittedHWM
		if !reflect.DeepEqual(beforeMeta, afterMeta) {
			return false
		}
	}
	return true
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
