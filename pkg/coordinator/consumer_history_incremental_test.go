package coordinator

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryRawCacheReusesOnlyVerifiedPrefix(t *testing.T) {
	c, r := newIndexFixture(t, 100)
	cache := &ConsumerHistoryRawCache{}
	first, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.NoError(t, err)
	require.Equal(t, 101, r.rawReads)
	r.rawReads = 0
	r.messages[0] = append(r.messages[0], encodedMetadataMessage(t, replayOffset("g", 1, 101, 101), 101))
	warm, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.NoError(t, err)
	require.Equal(t, 1, r.rawReads)
	cold, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, nil)
	require.NoError(t, err)
	require.Equal(t, cold.Removals(), warm.Removals())
	require.Greater(t, warm.RemovalCount(), first.RemovalCount())
	// Destructive storage changes invalidate the entire cached physical prefix.
	r.identity += ":rewrite"
	r.rawReads = 0
	_, err = c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.NoError(t, err)
	require.Equal(t, 102, r.rawReads)
	// An unannounced ordinary frame change cannot pass the fresh committed
	// replay comparison with a cached physical digest.
	r.messages[0][50] = encodedMetadataMessage(t, replayOffset("g", 1, 50, 49), 50)
	_, err = c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.ErrorContains(t, err, "raw and committed records differ")
}

func TestConsumerHistoryCompactOffsetChainsMatchSortedReplay(t *testing.T) {
	for _, scenario := range []string{"ordered", "out_of_order", "regression", "dropped_key", "conflicting_revision", "initial_offsets"} {
		t.Run(scenario, func(t *testing.T) {
			c, r := newIndexFixture(t, 100)
			switch scenario {
			case "out_of_order":
				r.messages[0][49] = encodedMetadataMessage(t, replayOffset("g", 1, 50, 50), 49)
				r.messages[0][50] = encodedMetadataMessage(t, replayOffset("g", 1, 49, 49), 50)
			case "regression":
				r.messages[0][50] = encodedMetadataMessage(t, replayOffset("g", 1, 50, 10), 50)
			case "dropped_key":
				record := replayOffset("g", 1, 50, 50)
				record.Offsets = []OffsetItem{{Partition: 1, Offset: 50}}
				r.messages[0][50] = encodedMetadataMessage(t, record, 50)
			case "conflicting_revision":
				r.messages[0][50] = encodedMetadataMessage(t, replayOffset("g", 1, 49, 50), 50)
			case "initial_offsets":
				record := replayRegistration("g", 1)
				record.InitialOffsets = []TopicOffsetSnapshot{{Topic: "events", Revision: 30, Offsets: []OffsetItem{{Partition: 0, Offset: 30}}}}
				r.messages[0][0] = encodedMetadataMessage(t, record, 0)
			}
			old, oldErr := c.certifyConsumerHistory(r, 0, 0, 101, true, nil, false)
			newPlan, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, nil)
			if oldErr != nil {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, old.Removals(), newPlan.Removals())
			require.Equal(t, old.subsequenceSafe, newPlan.subsequenceSafe)
		})
	}
}

func TestConsumerHistoryIncrementalCost(t *testing.T) {
	c, r := newIndexFixture(t, 10000)
	cache := &ConsumerHistoryRawCache{}
	for _, trial := range []struct {
		name    string
		cache   *ConsumerHistoryRawCache
		compact bool
	}{{"sorted_cold", nil, false}, {"compact_cold", cache, true}, {"compact_warm", cache, true}} {
		r.reads, r.rawReads = 0, 0
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		plan, err := c.certifyConsumerHistory(r, 0, 10000, 10001, true, trial.cache, trial.compact)
		elapsed := time.Since(start)
		runtime.ReadMemStats(&after)
		require.NoError(t, err)
		require.Zero(t, plan.RemovalCount())
		t.Logf("mode=%s elapsed=%s allocated_bytes=%d committed=%d raw=%d", trial.name, elapsed, after.TotalAlloc-before.TotalAlloc, r.reads, r.rawReads)
	}
}

func TestConsumerHistoryRawCacheRechecksTransactionSuffix(t *testing.T) {
	c, r := historyTransactionFixture(t, 3, types.TransactionMarkerCommit)
	cache := &ConsumerHistoryRawCache{}
	end := uint64(len(r.messages[0]))
	cold, err := c.prepareConsumerHistoryCompaction(r, 0, 0, end, true, cache)
	require.NoError(t, err)
	require.Equal(t, int(end), r.rawReads)
	r.rawReads = 0
	warm, err := c.prepareConsumerHistoryCompaction(r, 0, 0, end, true, cache)
	require.NoError(t, err)
	require.Equal(t, int(end)-2, r.rawReads, "only the ordinary prefix is reusable")
	require.Equal(t, cold.Removals(), warm.Removals())
	r.messages[0][3].ControlBatchValue = nil
	_, err = c.prepareConsumerHistoryCompaction(r, 0, 0, end, true, cache)
	require.Error(t, err, "transaction control corruption must be rechecked")
}

type interruptedHistoryRawReader struct {
	ConsumerMetadataIndexReader
	calls int
}

func (r *interruptedHistoryRawReader) ReadRawConsumerMetadataIndex(p int, next uint64, max int) ([]types.Message, error) {
	r.calls++
	if r.calls > 1 {
		return nil, errors.New("interrupted raw suffix")
	}
	return r.ConsumerMetadataIndexReader.ReadRawConsumerMetadataIndex(p, next, 1)
}

func TestConsumerHistoryRawCacheDiscardsInterruptedSuffix(t *testing.T) {
	c, r := newIndexFixture(t, 100)
	cache := &ConsumerHistoryRawCache{}
	_, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.NoError(t, err)
	for revision := uint64(101); revision <= 102; revision++ {
		r.messages[0] = append(r.messages[0], encodedMetadataMessage(t, replayOffset("g", 1, revision, revision), revision))
	}
	interrupted := &interruptedHistoryRawReader{ConsumerMetadataIndexReader: r}
	_, err = c.prepareConsumerHistoryCompaction(interrupted, 0, 0, 101, true, cache)
	require.ErrorContains(t, err, "interrupted raw suffix")
	r.rawReads = 0
	_, err = c.prepareConsumerHistoryCompaction(r, 0, 0, 101, true, cache)
	require.NoError(t, err)
	require.Equal(t, 103, r.rawReads, "a partially mutated cache entry must never survive")
}
