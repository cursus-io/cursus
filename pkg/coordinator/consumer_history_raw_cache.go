package coordinator

import (
	"crypto/sha256"
	"encoding"
	"hash"
	"maps"
)

// ConsumerHistoryRawCache reuses independently verified, transaction-free
// physical prefixes. It is owned by the single compaction worker. The fresh
// committed replay and all publication fences remain mandatory.
type ConsumerHistoryRawCache struct {
	entries map[int]*consumerHistoryRawSummary
	bytes   int
}

const consumerHistoryRawCacheBudget = 8 << 20

type consumerHistoryRawSummary struct {
	identity              string
	first, end, legacyCut uint64
	digest                hash.Hash
	subsequence           historySubsequenceProof
	producerLast          map[string]uint64
	producerHigh          map[string]historyProducerWitness
	protected             bool
	bytes                 int
}

func newConsumerHistoryRawSummary(b consumerReplayIndexPartition, legacyCut uint64) *consumerHistoryRawSummary {
	return &consumerHistoryRawSummary{
		identity: b.Identity, first: b.First, end: b.First, legacyCut: legacyCut,
		digest:       sha256.New(),
		subsequence:  historySubsequenceProof{valid: true, last: make(map[replayIndexKey]historyRecordOrder), sources: make(map[string]map[int]bool), unordered: make(map[string]bool)},
		producerLast: make(map[string]uint64),
		producerHigh: make(map[string]historyProducerWitness),
	}
}

func (c *ConsumerHistoryRawCache) take(p int, b consumerReplayIndexPartition, legacyCut uint64) *consumerHistoryRawSummary {
	if c != nil {
		old := c.entries[p]
		if old != nil {
			// Remove before mutating. A cancelled or failed suffix scan must
			// never leave a partially updated hash or inventory available.
			delete(c.entries, p)
			c.bytes -= old.bytes
			if old.identity == b.Identity && old.first == b.First && old.end <= b.End && old.legacyCut == legacyCut {
				return old
			}
		}
	}
	return newConsumerHistoryRawSummary(b, legacyCut)
}

func (c *ConsumerHistoryRawCache) remember(p int, s *consumerHistoryRawSummary) {
	if c == nil || s.protected || !s.subsequence.valid {
		return
	}
	size := s.estimatedBytes()
	if size > consumerHistoryRawCacheBudget {
		return
	}
	if c.bytes+size > consumerHistoryRawCacheBudget {
		*c = ConsumerHistoryRawCache{}
	}
	if c.entries == nil {
		c.entries = make(map[int]*consumerHistoryRawSummary)
	}
	s.bytes = size
	c.entries[p] = s
	c.bytes += size
}

func (s *consumerHistoryRawSummary) estimatedBytes() int {
	// Conservative accounting includes map/key overhead and string backing
	// storage. Transaction histories are always read from disk; a cached
	// signature cannot authorize hiding or retiring a control or intent.
	size := 512 + len(s.identity)
	for group := range s.subsequence.sources {
		size += 256 + len(group)
	}
	for key := range s.subsequence.last {
		size += 128 + len(key.group) + len(key.kind) + len(key.topic)
	}
	for group := range s.subsequence.unordered {
		size += 64 + len(group)
	}
	for producer := range s.producerLast {
		size += 192 + 2*len(producer)
	}
	return size
}

// freeze saves the ordinary prefix immediately before the first transactional
// frame. Raw transaction evidence is scanned again from that point on, even
// when the physical source has not changed.
func (s *consumerHistoryRawSummary) freeze(end uint64) *consumerHistoryRawSummary {
	if end <= s.first || !s.subsequence.valid || s.estimatedBytes() > consumerHistoryRawCacheBudget {
		return nil
	}
	data, err := s.digest.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return nil
	}
	digest := sha256.New()
	if err := digest.(encoding.BinaryUnmarshaler).UnmarshalBinary(data); err != nil {
		return nil
	}
	prefix := *s
	prefix.end, prefix.digest = end, digest
	prefix.producerHigh = maps.Clone(s.producerHigh)
	prefix.producerLast = maps.Clone(s.producerLast)
	prefix.subsequence.last = maps.Clone(s.subsequence.last)
	prefix.subsequence.unordered = maps.Clone(s.subsequence.unordered)
	prefix.subsequence.sources = make(map[string]map[int]bool, len(s.subsequence.sources))
	for group, partitions := range s.subsequence.sources {
		prefix.subsequence.sources[group] = maps.Clone(partitions)
	}
	return &prefix
}
