package disk

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"

	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryContinuityAcrossReopen(t *testing.T) {
	ctx := context.Background()
	cfg := consumerHistoryDiskConfig(t, t.TempDir())
	replay := openConsumerHistoryDisks(t, cfg, 100, true)
	handler := replay.handlers[0]
	before, _, err := handler.ConsumerHistoryPrefixDigest(ctx, 0, replay.end)
	require.NoError(t, err)
	physicalBefore, err := handler.RetainedPrefixContext(ctx, 0, replay.end)
	require.NoError(t, err)

	c := historyDiskCoordinator(t, cfg, replay)
	removed, _, _, err := certifyAndRewriteHistorySegment(t, c, replay, 0, nil)
	require.NoError(t, err)
	require.Positive(t, removed)
	closeConsumerHistoryDisks(t, replay)
	replay = openConsumerHistoryDisks(t, cfg, 100, false)
	handler = replay.handlers[0]
	physicalAfter, err := handler.RetainedPrefixContext(ctx, 0, replay.end)
	require.NoError(t, err)
	require.NotEqual(t, physicalBefore.Proof.Digest, physicalAfter.Proof.Digest)
	reopened, generation, err := handler.ConsumerHistoryPrefixDigest(ctx, 0, replay.end)
	require.NoError(t, err)
	require.Equal(t, before, reopened)
	require.Equal(t, physicalAfter.ContentGeneration, generation)

	info, err := os.Stat(handler.GetSegmentPath(0))
	require.NoError(t, err)
	path := historyDigestPath(handler.GetSegmentPath(0), info.Size())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Len(t, data, len(historyDigestMagic)+removed*historyDigestEntrySize+32)
	data[len(historyDigestMagic)+8] ^= 1
	require.NoError(t, os.WriteFile(path, data, 0o600))
	_, _, err = handler.ConsumerHistoryPrefixDigest(ctx, 0, replay.end)
	require.ErrorIs(t, err, ErrConsumerHistoryProofUnavailable, "a warm prefix must recheck omission evidence")
	closeConsumerHistoryDisks(t, replay)
	replay = openConsumerHistoryDisks(t, cfg, 100, false)
	handler = replay.handlers[0]
	_, _, err = handler.ConsumerHistoryPrefixDigest(ctx, 0, replay.end)
	require.ErrorIs(t, err, ErrConsumerHistoryProofUnavailable)
	raw, err := handler.RetainedPrefixContext(ctx, 0, replay.end)
	require.NoError(t, err)
	require.Equal(t, physicalAfter.Proof, raw.Proof)
}

func TestConsumerHistoryEvidenceMergeSurvivesRetry(t *testing.T) {
	dir := t.TempDir()
	previous, empty := filepath.Join(dir, "previous.log"), filepath.Join(dir, "empty.log")
	first := historyDigest{offset: 1, digest: [32]byte{1}}
	second := historyDigest{offset: 9, digest: [32]byte{2}}
	require.NoError(t, writeHistoryDigests(historyDigestPath(previous, 512), []historyDigest{first}))
	require.NoError(t, writeHistoryDigests(historyDigestPath(empty, 0), []historyDigest{second}))
	for range 2 {
		merged, err := mergePrunedHistoryDigests(previous, 512, empty, 8)
		require.NoError(t, err)
		require.True(t, merged)
		entries, err := readHistoryDigests(historyDigestPath(previous, 512))
		require.NoError(t, err)
		require.Equal(t, []historyDigest{first, second}, entries)
	}
	require.FileExists(t, historyDigestPath(empty, 0), "prune removes the old boundary only after the merge")
}

func TestConsumerHistoryPrunedSegmentRetainsOriginalProofAcrossReopen(t *testing.T) {
	ctx := context.Background()
	cfg := consumerHistoryDiskConfig(t, t.TempDir())
	d, err := NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	defer func() { _ = d.Close() }()
	for offset := uint64(0); offset < 9; offset++ {
		message := types.DiskMessage{Topic: config.ConsumerOffsetsTopicName, Offset: offset, Payload: "history"}
		require.NoError(t, d.WriteBatchSync([]types.DiskMessage{message}))
		if offset == 2 || offset == 5 {
			rollCompactionSegment(t, d)
		}
	}
	before, _, err := d.ConsumerHistoryPrefixDigest(ctx, 0, 9)
	require.NoError(t, err)
	var evidence []historyDigest
	require.NoError(t, scanCompactionSegment(d.GetSegmentPath(3), 3, false, false, func(frame compactionFrame) error {
		digest, err := historyRecordDigest(frame.message)
		if err == nil {
			evidence = append(evidence, historyDigest{offset: frame.message.Offset, digest: digest})
		}
		return err
	}))
	d.maintenanceMu.Lock()
	_, _, _, err = d.rewriteClosedSegmentWithEvidence(3, false, func(types.DiskMessage) bool { return true }, nil, evidence)
	if err == nil {
		err = d.pruneEmptyConsumerHistorySegment(3, nil)
	}
	d.maintenanceMu.Unlock()
	require.NoError(t, err)
	require.NoFileExists(t, d.GetSegmentPath(3))
	require.NoError(t, d.Close())

	d, err = NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	after, _, err := d.ConsumerHistoryPrefixDigest(ctx, 0, 9)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestConsumerHistoryProofResumesCompletedChunks(t *testing.T) {
	cfg := consumerHistoryDiskConfig(t, t.TempDir())
	handler, err := NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	defer func() { _ = handler.Close() }()
	records := make([]types.DiskMessage, 600)
	for offset := range records {
		records[offset] = types.DiskMessage{Topic: config.ConsumerOffsetsTopicName, Offset: uint64(offset), Payload: "history"}
	}
	require.NoError(t, handler.WriteBatchSync(records))
	ctx := retainedPageTestContext{Context: context.Background(), check: func() error {
		if handler.retainedPrefixWork.DecodedFrames >= 300 {
			return context.DeadlineExceeded
		}
		return nil
	}}
	digest, _, err := handler.ConsumerHistoryPrefixDigest(ctx, 0, 600)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, digest)
	require.NotEmpty(t, handler.consumerHistoryPrefixes)
	committed := handler.consumerHistoryPrefixes[len(handler.consumerHistoryPrefixes)-1].cursor.End
	require.Equal(t, uint64(retainedPageChunkRecords), committed)
	decoded := handler.RetainedPrefixWorkSnapshot().DecodedFrames
	digest, _, err = handler.ConsumerHistoryPrefixDigest(context.Background(), 0, 600)
	require.NoError(t, err)
	require.Equal(t, 600-committed, handler.RetainedPrefixWorkSnapshot().DecodedFrames-decoded)

	fresh, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	defer func() { _ = fresh.Close() }()
	require.NoError(t, fresh.WriteBatchSync(records))
	want, _, err := fresh.ConsumerHistoryPrefixDigest(context.Background(), 0, 600)
	require.NoError(t, err)
	require.Equal(t, want, digest)
}

func TestPendingCompactedRangeRecoversAlreadyInstalledHistory(t *testing.T) {
	ctx := context.Background()
	cfg := consumerHistoryDiskConfig(t, t.TempDir())
	d, err := NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	record := types.DiskMessage{Topic: config.ConsumerOffsetsTopicName, Offset: 1, Payload: "retained"}
	gaps := []ConsumerHistoryGap{
		{Offset: 0, Digest: hex.EncodeToString(make([]byte, 32))},
		{Offset: 2, Digest: hex.EncodeToString(make([]byte, 32))},
	}
	for _, invalid := range [][]ConsumerHistoryGap{
		gaps[:1], {gaps[0], gaps[0]}, {gaps[0], {Offset: 1, Digest: gaps[1].Digest}},
		{gaps[0], {Offset: 3, Digest: gaps[1].Digest}}, {gaps[0], {Offset: 2, Digest: "invalid"}},
	} {
		require.Error(t, d.WriteCompactedReplicaRangeWithHistory(0, 3, []types.DiskMessage{record}, invalid))
		require.Equal(t, uint64(0), d.GetAbsoluteOffset())
		require.NoFileExists(t, compactedRangePendingPath(d.BaseName))
	}

	history, err := decodeCompactedRangeHistory(0, 3, []types.DiskMessage{record}, gaps)
	require.NoError(t, err)
	transaction, err := d.stageCompactedReplicaRange(0, 3, []types.DiskMessage{record}, history)
	require.NoError(t, err)
	logPath := d.GetSegmentPath(0)
	require.NoError(t, d.Close())

	// Simulate interruption after marker and proof publication, before pending cleanup.
	require.NoError(t, replaceCompactedFile(compactedRangeTempPath(logPath), logPath))
	indexPath := d.GetIndexPath(0)
	require.NoError(t, replaceCompactedFile(compactedRangeTempPath(indexPath), indexPath))
	require.NoError(t, writeCompactionMarker(logPath, transaction.LogSize, true))
	require.NoError(t, replaceCompactedFile(compactedRangeHistoryTempPath(logPath), historyDigestPath(logPath, transaction.LogSize)))
	d, err = NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close()) }()
	require.NoFileExists(t, compactedRangePendingPath(d.BaseName))
	require.Equal(t, uint64(3), d.GetAbsoluteOffset())
	page, err := d.ReadConsumerHistoryRetainedPage(ctx, 0, 3, 2, 4096)
	require.NoError(t, err)
	require.Equal(t, gaps, page.HistoryGaps)
	require.Equal(t, []uint64{1}, messageOffsets(page.Messages))
	_, _, err = d.ConsumerHistoryPrefixDigest(ctx, 0, 3)
	require.NoError(t, err)
}

func TestConsumerHistoryBootstrapInventoriesDigestEvidence(t *testing.T) {
	const base = "data/__consumer_offsets_0"
	require.True(t, bootstrapOwnedName(base, "__consumer_offsets_0_segment_00000000000000000000.log.compacted-8192.history"))
	require.False(t, bootstrapOwnedName(base, "__consumer_offsets_0_segment_00000000000000000000.log.compacted-8192.history.other"))
}

func TestConsumerHistoryEvidenceMergeDefersUnbalancedPredecessor(t *testing.T) {
	dir := t.TempDir()
	previous, empty := filepath.Join(dir, "previous.log"), filepath.Join(dir, "empty.log")
	prefix := make([]historyDigest, 10000)
	for i := range prefix {
		prefix[i] = historyDigest{offset: uint64(i), digest: [32]byte{1}}
	}
	suffix := []historyDigest{{offset: 10000, digest: [32]byte{2}}}
	prefixPath, suffixPath := historyDigestPath(previous, 0), historyDigestPath(empty, 0)
	require.NoError(t, writeHistoryDigests(prefixPath, prefix))
	require.NoError(t, writeHistoryDigests(suffixPath, suffix))
	before, err := os.ReadFile(prefixPath)
	require.NoError(t, err)
	for range 10 {
		merged, err := mergePrunedHistoryDigests(previous, 0, empty, 10000)
		require.NoError(t, err)
		require.False(t, merged)
	}
	after, err := os.ReadFile(prefixPath)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.FileExists(t, suffixPath)

	// An interrupted merge from the old unbalanced policy must still finish
	// when both sidecars contain the exact same suffix.
	require.NoError(t, os.Remove(prefixPath))
	require.NoError(t, writeHistoryDigests(prefixPath, append(prefix, suffix...)))
	merged, err := mergePrunedHistoryDigests(previous, 0, empty, 10000)
	require.NoError(t, err)
	require.True(t, merged)
}

func TestConsumerHistoryEvidenceMergeRejectsCorruptCompanion(t *testing.T) {
	dir := t.TempDir()
	previous, empty := filepath.Join(dir, "previous.log"), filepath.Join(dir, "empty.log")
	prefix := historyDigestPath(previous, 0)
	suffix := historyDigestPath(empty, 0)
	require.NoError(t, writeHistoryDigests(prefix, []historyDigest{{offset: 1, digest: [32]byte{1}}}))
	require.NoError(t, os.WriteFile(suffix, []byte("corrupt"), 0600))
	merged, err := mergePrunedHistoryDigests(previous, 0, empty, 2)
	require.ErrorIs(t, err, ErrConsumerHistoryProofUnavailable)
	require.False(t, merged)
	require.FileExists(t, suffix)
	require.NoError(t, os.Remove(suffix))
	require.NoError(t, writeHistoryDigests(suffix, []historyDigest{{offset: 2, digest: [32]byte{2}}}))
	require.NoError(t, os.WriteFile(prefix, []byte("corrupt"), 0600))
	merged, err = mergePrunedHistoryDigests(previous, 0, empty, 2)
	require.ErrorIs(t, err, ErrConsumerHistoryProofUnavailable)
	require.False(t, merged)
	require.FileExists(t, suffix)
}

func TestConsumerHistoryBalancedPrunePreservesHistoryAcrossReopen(t *testing.T) {
	ctx := context.Background()
	cfg := consumerHistoryDiskConfig(t, t.TempDir())
	d, err := NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	defer func() { _ = d.Close() }()
	lengths := []int{1, maxSmallHistoryMergeEntries + 8, 3, maxSmallHistoryMergeEntries + 8, 1}
	var bases []uint64
	var end uint64
	for i, length := range lengths {
		bases = append(bases, end)
		batch := make([]types.DiskMessage, length)
		for j := range batch {
			batch[j] = types.DiskMessage{Topic: config.ConsumerOffsetsTopicName, Offset: end, Payload: "history"}
			end++
		}
		require.NoError(t, d.WriteBatchSync(batch))
		if i+1 < len(lengths) {
			rollCompactionSegment(t, d)
		}
	}
	before, _, err := d.ConsumerHistoryPrefixDigest(ctx, 0, end)
	require.NoError(t, err)
	for _, base := range bases[1 : len(bases)-1] {
		var evidence []historyDigest
		require.NoError(t, scanCompactionSegment(d.GetSegmentPath(base), base, false, false, func(frame compactionFrame) error {
			digest, err := historyRecordDigest(frame.message)
			if err == nil {
				evidence = append(evidence, historyDigest{offset: frame.message.Offset, digest: digest})
			}
			return err
		}))
		d.maintenanceMu.Lock()
		_, _, _, rewriteErr := d.rewriteClosedSegmentWithEvidence(base, false, func(types.DiskMessage) bool { return true }, nil, evidence)
		if rewriteErr == nil {
			rewriteErr = d.pruneEmptyConsumerHistorySegment(base, nil)
		}
		d.maintenanceMu.Unlock()
		require.NoError(t, rewriteErr)
	}
	require.FileExists(t, d.GetSegmentPath(bases[2]), "unbalanced adjacent evidence keeps its original boundary")
	after, _, err := d.ConsumerHistoryPrefixDigest(ctx, 0, end)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, d.Close())
	d, err = NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, 0)
	require.NoError(t, err)
	after, _, err = d.ConsumerHistoryPrefixDigest(ctx, 0, end)
	require.NoError(t, err)
	require.Equal(t, before, after)

	// Once neighbouring empty ranges grow to comparable sizes they can be
	// reclaimed using the same checked merge protocol.
	segments, err := d.ConsumerHistorySegments(ctx, end)
	require.NoError(t, err)
	for _, segment := range segments {
		if !segment.Prunable() {
			continue
		}
		first, _ := segment.Range()
		d.maintenanceMu.Lock()
		pruneErr := d.pruneEmptyConsumerHistorySegment(first, nil)
		d.maintenanceMu.Unlock()
		require.NoError(t, pruneErr)
	}
	require.NoFileExists(t, d.GetSegmentPath(bases[2]))
	after, _, err = d.ConsumerHistoryPrefixDigest(ctx, 0, end)
	require.NoError(t, err)
	require.Equal(t, before, after)
}
