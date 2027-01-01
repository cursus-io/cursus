package disk

import (
	"errors"
	"sort"
)

// The full exporter owns the maintenance and append gates. Read only evidence
// for offsets in this physical segment's part of the immutable snapshot cut.
// A predecessor can already carry its successor's hashes before prune commits.
func bootstrapSegmentHistory(path string, size int64, start, end uint64) ([]historyDigest, error) {
	entries, err := readHistoryDigests(historyDigestPath(path, size))
	if errors.Is(err, ErrConsumerHistoryProofUnavailable) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	first := sort.Search(len(entries), func(i int) bool { return entries[i].offset >= start })
	last := sort.Search(len(entries), func(i int) bool { return entries[i].offset >= end })
	return entries[first:last], nil
}
