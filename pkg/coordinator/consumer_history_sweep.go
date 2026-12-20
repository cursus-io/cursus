package coordinator

import (
	"fmt"
	"sort"
)

// A sweep certifies a closed prefix once and publishes its segments in physical
// order. Each publication must preserve replay on its own. Ordinary state
// outside the ordered proof can contribute superseded offset snapshots while
// retaining the rest of that group's records.
type ConsumerHistorySweep struct {
	plan    *ConsumerHistoryCompactionPlan
	next    uint64
	pending *ConsumerHistoryCompactionPlan
}

type historyRecordOrder struct {
	epoch, revision uint64
	version         int
}

type historySubsequenceProof struct {
	valid     bool
	last      map[replayIndexKey]historyRecordOrder
	sources   map[string]map[int]bool
	unordered map[string]bool
}

func (s *historySubsequenceProof) observe(p, target int, r ConsumerMetadataRecord) {
	if r.Group == "" {
		return
	}
	// Version-7 intents are routed by transactional ID, independently from the
	// group's ordinary snapshots. They never supply materialized replay state.
	// Their separate retirement proof retains the final provenance/producer
	// witness and orders each intent before its control removal. Counting them
	// as a second ordinary source would force every real cross-owner transaction
	// back to a complete-history scan for each segment.
	if r.Type == ConsumerMetadataRecordTransactionalOffsetSnapshot && r.Version == ConsumerMetadataRecordVersionTransactionHistory {
		return
	}
	if s.sources[r.Group] == nil {
		s.sources[r.Group] = make(map[int]bool)
	}
	s.sources[r.Group][p] = true
	if p != target || r.Type == ConsumerMetadataRecordTransactionalOffsetSnapshot {
		return
	}
	key := replayIndexRecordKey(r)
	if old, exists := s.last[key]; exists {
		if r.Epoch < old.epoch || r.Epoch == old.epoch && (r.Revision < old.revision || r.Type == ConsumerMetadataRecordLifecycleSnapshot && r.Version != old.version) {
			s.unordered[r.Group] = true
		}
	}
	s.last[key] = historyRecordOrder{r.Epoch, r.Revision, r.Version}
}

func (s *historySubsequenceProof) orderedGroup(group string, target int) bool {
	partitions := s.sources[group]
	return partitions[target] && len(partitions) == 1 && !s.unordered[group]
}

func (s *historySubsequenceProof) safe(target int) bool {
	if !s.valid {
		return false
	}
	for group, partitions := range s.sources {
		if partitions[target] && !s.orderedGroup(group, target) {
			return false
		}
	}
	return true
}

// Sweep converts a whole closed-prefix certificate to an ordered sweep only
// when its separately checked intermediate-state proof is available.
func (p *ConsumerHistoryCompactionPlan) Sweep() (*ConsumerHistorySweep, bool) {
	if !p.subsequenceSafe {
		return nil, false
	}
	return &ConsumerHistorySweep{plan: p, next: p.first}, true
}

// Segment returns the next non-overlapping atomic range. Call Published only
// after successful checked installation, or abandon the entire sweep on error.
func (s *ConsumerHistorySweep) Segment(first, end uint64) (*ConsumerHistoryCompactionPlan, error) {
	if s == nil || s.pending != nil || first != s.next || first >= end || end > s.plan.end {
		return nil, fmt.Errorf("consumer history sweep range is out of order")
	}
	p := *s.plan
	p.first, p.end = first, end
	p.bounds = append([]consumerReplayIndexPartition(nil), s.plan.bounds...)
	start := sort.Search(len(s.plan.removed), func(i int) bool { return s.plan.removed[i].Offset >= first })
	stop := sort.Search(len(s.plan.removed), func(i int) bool { return s.plan.removed[i].Offset >= end })
	p.removed = s.plan.removed[start:stop:stop]
	s.pending = &p
	return &p, nil
}

// Published rebases only our own successful rewrite's identity. The controller
// calls this inside the original installation callback, after validating all
// old identities and while replacement is still excluded. It is not a general
// certificate refresh: failed/external writes must discard the sweep.
func (s *ConsumerHistorySweep) Published(p *ConsumerHistoryCompactionPlan, identity string) error {
	if s == nil || p == nil || s.pending != p || identity == "" {
		return fmt.Errorf("invalid consumer history sweep publication")
	}
	s.plan.bounds[p.partition].Identity = identity
	s.next = p.end
	s.pending = nil
	return nil
}

// SkipUnchanged advances an ordered sweep over an identity operation. A later
// actual publication must still validate the original source identities and
// authority; skipping cannot rebase any source or remove any record.
func (s *ConsumerHistorySweep) SkipUnchanged(p *ConsumerHistoryCompactionPlan) error {
	if s == nil || p == nil || s.pending != p || len(p.removed) != 0 {
		return fmt.Errorf("invalid unchanged consumer history sweep range")
	}
	s.next = p.end
	s.pending = nil
	return nil
}
