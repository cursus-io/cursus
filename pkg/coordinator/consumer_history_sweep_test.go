package coordinator

import (
	"fmt"
	"testing"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

type historySweepReader struct {
	ConsumerMetadataIndexReader
	identity string
}

func (r *historySweepReader) ConsumerMetadataIndexIdentity(p int) (string, error) {
	if p == 0 {
		return r.identity, nil
	}
	return r.ConsumerMetadataIndexReader.ConsumerMetadataIndexIdentity(p)
}

func TestConsumerHistorySweepEveryIntermediateReplay(t *testing.T) {
	for _, mode := range []string{"ordinary", "transaction", "cross_partition_transaction", "mixed_ordinary_transaction"} {
		t.Run(mode, func(t *testing.T) {
			transactions := mode != "ordinary"
			c, base := newIndexFixture(t, 1000)
			var source ConsumerMetadataIndexReader = base
			if transactions {
				var r *historyTransactionReader
				c, r = historyTransactionFixture(t, 100, types.TransactionMarkerCommit)
				base, source = r.replayIndexTestReader, r
			}
			end := uint64(len(base.messages[0]))
			base.end = map[int]uint64{0: end}
			if mode == "cross_partition_transaction" {
				// Real transaction routing differs from ordinary group routing.
				// Intents contribute provenance but never materialized offsets.
				base.messages[1] = append([]types.Message(nil), base.messages[0][:2]...)
				base.messages[0] = base.messages[0][2:]
				base.end[1] = 2
			}
			mixed := mode == "mixed_ordinary_transaction"
			if mixed {
				base.messages[1] = []types.Message{base.messages[0][0]}
				base.end[1] = 1
			}
			reader := &historySweepReader{source, base.identity}
			source = reader
			full, err := c.PrepareFullConsumerMetadataReplay(source)
			require.NoError(t, err)
			whole, err := c.prepareConsumerHistoryCompaction(source, 0, 0, end, mixed, nil)
			require.NoError(t, err)
			sweep, safe := whole.Sweep()
			require.True(t, safe)
			work, _ := whole.ReadWork()
			records := end
			if mixed {
				records++
			}
			require.Equal(t, int64(3*records), work)
			for first := uint64(0); first < end; {
				// Single-frame segments deliberately separate intent and marker.
				width := uint64(17)
				if transactions {
					width = 1
				}
				stop := min(first+width, end)
				p, err := sweep.Segment(first, stop)
				require.NoError(t, err)
				require.NoError(t, c.ValidateConsumerHistoryCompaction(source, p))
				applyHistoryPlanToFixture(base, p)
				reader.identity = fmt.Sprintf("own-publication-%d", stop)
				require.NoError(t, sweep.Published(p, reader.identity))
				// A cache miss/restart at EVERY publication observes exact state.
				c.cfg.ConsumerRecoveryIndexEnabled = false
				replay, err := c.PrepareFullConsumerMetadataReplay(source)
				require.NoError(t, err)
				require.Equal(t, full.scratch.ExportState(), replay.scratch.ExportState())
				require.Equal(t, full.scratch.metadataSources, replay.scratch.metadataSources)
				first = stop
			}
			want := 2
			if transactions {
				want = 4
			}
			if mode == "cross_partition_transaction" {
				want = 2
			}
			require.Len(t, base.messages[0], want)
		})
	}
}

func TestConsumerHistorySweepMixedSourcesEveryIntermediateReplay(t *testing.T) {
	for _, test := range []struct {
		name      string
		legacy    bool
		unordered bool
	}{
		{name: "ordered_offsets"},
		{name: "covered_legacy_prefix", legacy: true},
		{name: "unordered_offsets", unordered: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, base := newIndexFixture(t, 40)
			if test.unordered {
				first, second := base.messages[0][1], base.messages[0][2]
				first.Offset, second.Offset = second.Offset, first.Offset
				base.messages[0][1], base.messages[0][2] = second, first
			}
			// A duplicate registration could be removed from a single atomic
			// range. Leave both registrations when only offsets are proven safe.
			duplicate := base.messages[0][0]
			duplicate.Offset = 41
			base.messages[0] = append(base.messages[0], duplicate)
			base.messages[1] = []types.Message{
				encodedMetadataMessage(t, replayOffset("g", 1, 1, 1), 0),
				encodedMetadataMessage(t, replayOffset("g", 1, 41, 41), 1),
			}

			var prefix uint64
			if test.legacy {
				prefix = 1
				for i := range base.messages[0] {
					base.messages[0][i].Offset++
				}
				covered := types.Message{Key: "legacy", Payload: "{\"group\":\"g\",\"topic\":\"events\",\"partition\":0,\"offset\":0}"}
				base.messages[0] = append([]types.Message{covered}, base.messages[0]...)
				c.checkpointStartOffsets = make([]uint64, c.offsetTopicPartitionCount)
				c.checkpointStartOffsets[0] = prefix
			}
			end := uint64(len(base.messages[0]))
			base.end = map[int]uint64{0: end, 1: 2}
			reader := &historySweepReader{base, base.identity}

			full, err := c.PrepareFullConsumerMetadataReplay(reader)
			require.NoError(t, err)
			whole, err := c.prepareConsumerHistoryCompaction(reader, 0, 0, end, true, nil)
			require.NoError(t, err)
			sweep, ok := whole.Sweep()
			require.True(t, ok)
			require.Len(t, whole.Removals(), 39)
			work, _ := whole.ReadWork()
			normalWork := int64(3*(end+2) - prefix)
			if test.legacy {
				require.Equal(t, normalWork, work)
			} else {
				// The cross-partition revision order requires strict sorted
				// replay. Account for the discarded fast attempt, at most one
				// additional committed pass through this fixture.
				require.Greater(t, work, normalWork)
				require.LessOrEqual(t, work, normalWork+int64(end+2))
			}
			for first := uint64(0); first < end; {
				stop := min(first+5, end)
				proof, err := sweep.Segment(first, stop)
				require.NoError(t, err)
				require.NoError(t, c.ValidateConsumerHistoryCompaction(reader, proof))
				applyHistoryPlanToFixture(base, proof)
				reader.identity = fmt.Sprintf("own-publication-%d", stop)
				require.NoError(t, sweep.Published(proof, reader.identity))

				replayed, err := c.PrepareFullConsumerMetadataReplay(reader)
				require.NoError(t, err)
				require.Equal(t, full.scratch.ExportState(), replayed.scratch.ExportState())
				require.Equal(t, full.scratch.metadataSources, replayed.scratch.metadataSources)
				first = stop
			}
			var offsets []uint64
			for _, record := range base.messages[0] {
				offsets = append(offsets, record.Offset)
			}
			want := []uint64{prefix, 40 + prefix, 41 + prefix}
			if test.legacy {
				want = append([]uint64{0}, want...)
			}
			require.Equal(t, want, offsets)
		})
	}
}

func TestConsumerHistorySweepFallsBackWhenOnlyMixedRegistrationsCanBeRemoved(t *testing.T) {
	c, r := newIndexFixture(t, 0)
	duplicate := r.messages[0][0]
	duplicate.Offset = 1
	r.messages[0] = append(r.messages[0], duplicate)
	r.messages[1] = []types.Message{r.messages[0][0]}
	r.end = map[int]uint64{0: 2, 1: 1}

	sweepPlan, err := c.prepareConsumerHistoryCompaction(r, 0, 0, 2, true, nil)
	require.NoError(t, err)
	_, ok := sweepPlan.Sweep()
	require.False(t, ok)
	require.Empty(t, sweepPlan.Removals())

	atomic, err := c.PrepareConsumerHistoryCompaction(r, 0, 0, 2)
	require.NoError(t, err)
	require.Len(t, atomic.Removals(), 1)
	require.EqualValues(t, 1, atomic.Removals()[0].Offset)
}

func TestConsumerHistorySweepCannotSkipIntentOrAcceptExternalMutation(t *testing.T) {
	c, r := historyTransactionFixture(t, 3, types.TransactionMarkerCommit)
	whole, err := c.PrepareConsumerHistoryCompaction(r, 0, 0, 8)
	require.NoError(t, err)
	sweep, ok := whole.Sweep()
	require.True(t, ok)
	_, err = sweep.Segment(3, 4)
	require.Error(t, err, "cannot publish marker before its intent")
	p, err := sweep.Segment(0, 3)
	require.NoError(t, err)
	_, err = sweep.Segment(3, 4)
	require.Error(t, err, "pending installation must be acknowledged first")
	r.identity = "external-bootstrap"
	require.ErrorContains(t, c.ValidateConsumerHistoryCompaction(r, p), "source changed")
}

func TestConsumerHistorySweepDeclinesNonCompositionalHistory(t *testing.T) {
	for _, kind := range []string{"revision_regression", "multiple_sources"} {
		t.Run(kind, func(t *testing.T) {
			c, r := newIndexFixture(t, 10)
			if kind == "revision_regression" {
				m := r.messages[0][1]
				m.Offset = 11
				r.messages[0] = append(r.messages[0], m)
			} else {
				r.messages[1] = []types.Message{encodedMetadataMessage(t, replayOffset("g", 1, 1, 1), 0)}
			}
			end := uint64(len(r.messages[0]))
			p, err := c.PrepareConsumerHistoryCompaction(r, 0, 0, end)
			require.NoError(t, err, "single atomic range still has a full replay proof")
			_, safe := p.Sweep()
			require.False(t, safe)
		})
	}
}

func TestConsumerHistorySweepSkipsUnchangedRangeWithoutRebasing(t *testing.T) {
	c, r := newIndexFixture(t, 10)
	plan, err := c.PrepareConsumerHistoryCompaction(r, 0, 0, 11)
	require.NoError(t, err)
	sweep, safe := plan.Sweep()
	require.True(t, safe)
	unchanged, err := sweep.Segment(0, 1)
	require.NoError(t, err)
	require.Zero(t, unchanged.RemovalCount())
	require.NoError(t, sweep.SkipUnchanged(unchanged))
	next, err := sweep.Segment(1, 2)
	require.NoError(t, err)
	require.Positive(t, next.RemovalCount())
	require.Error(t, sweep.SkipUnchanged(next))
	r.identity = "external-change"
	require.ErrorContains(t, c.ValidateConsumerHistoryCompaction(r, next), "source changed")
}
