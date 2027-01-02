package disk

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync/atomic"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
)

// ConsumerHistorySegment is a local, nonserializable closed-segment witness.
// It is captured BEFORE certification; a later generation can never authorize
// installation of a plan prepared against an earlier prefix.
type ConsumerHistorySegment struct {
	owner      *DiskHandler
	generation ContentGeneration
	first, end uint64
	empty      bool
	prunable   bool
}

func (s ConsumerHistorySegment) Range() (uint64, uint64) { return s.first, s.end }

func (s ConsumerHistorySegment) Empty() bool { return s.empty }

// Prunable reports whether an empty segment has a balanced evidence merge candidate.
// The checked installation still validates the sidecars and range.
func (s ConsumerHistorySegment) Prunable() bool { return s.prunable }

// Publication already holds consumer admission and the FSM fence. Never
// queue behind another disk maintenance pass while blocking foreground work.
var errHistoryMaintenanceBusy = errors.New("consumer history publication deferred: disk maintenance busy")

// RefreshConsumerHistorySegment is used only after the coordinator validates
// the sweep's current prefix generation. Recheck the physical boundaries and
// capture a fresh storage witness without statting every other segment again.
func (d *DiskHandler) RefreshConsumerHistorySegment(ctx context.Context, old ConsumerHistorySegment) (ConsumerHistorySegment, error) {
	if old.owner != d || ctx.Err() != nil {
		return ConsumerHistorySegment{}, ErrStaleContentGeneration
	}
	if !d.maintenanceMu.TryLock() {
		return ConsumerHistorySegment{}, errHistoryMaintenanceBusy
	}
	defer d.maintenanceMu.Unlock()
	if !d.mu.TryLock() {
		return ConsumerHistorySegment{}, errHistoryMaintenanceBusy
	}
	defer d.mu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return ConsumerHistorySegment{}, err
	}
	i := sort.Search(len(d.segments), func(i int) bool { return d.segments[i] >= old.first })
	if i+1 >= len(d.segments) || d.segments[i] != old.first || d.segments[i+1] != old.end || old.first == d.CurrentSegment {
		return ConsumerHistorySegment{}, ErrStaleContentGeneration
	}
	info, err := os.Stat(d.GetSegmentPath(old.first))
	if err != nil {
		return ConsumerHistorySegment{}, err
	}
	empty := info.Size() == 0
	prunable, err := d.consumerHistoryPrunable(d.segments, i, empty)
	if err != nil {
		return ConsumerHistorySegment{}, err
	}
	return ConsumerHistorySegment{d, d.contentGenerationLocked(), old.first, old.end, empty, prunable}, nil
}

func (d *DiskHandler) ConsumerHistorySegments(ctx context.Context, committed uint64) ([]ConsumerHistorySegment, error) {
	if !d.internalMetadata || d.topicName != config.ConsumerOffsetsTopicName {
		return nil, fmt.Errorf("consumer history requires offsets storage")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Internal generic compaction returns before invoking a partition gate;
	// unlike application compaction it cannot invert visibility/maintenance.
	unlock, err := lockProofContext(ctx, &d.maintenanceMu)
	if err != nil {
		return nil, err
	}
	defer unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return nil, err
	}
	segments := append([]uint64(nil), d.segments...)
	sort.Slice(segments, func(i, j int) bool { return segments[i] < segments[j] })
	var result []ConsumerHistorySegment
	for i := 0; i+1 < len(segments); i++ {
		if segments[i] != d.CurrentSegment && segments[i+1] <= committed {
			info, err := os.Stat(d.GetSegmentPath(segments[i]))
			if err != nil {
				return nil, err
			}
			// The first empty segment is a retained-start anchor, not work.
			if i == 0 && info.Size() == 0 {
				continue
			}
			empty := info.Size() == 0
			prunable, err := d.consumerHistoryPrunable(segments, i, empty)
			if err != nil {
				return nil, err
			}
			result = append(result, ConsumerHistorySegment{d, d.contentGenerationLocked(), segments[i], segments[i+1], empty, prunable})
		}
	}
	return result, nil
}

func (d *DiskHandler) consumerHistoryPrunable(segments []uint64, index int, empty bool) (bool, error) {
	if !empty || index == 0 {
		return false, nil
	}
	previous := d.GetSegmentPath(segments[index-1])
	info, err := os.Stat(previous)
	if err != nil {
		return false, err
	}
	return historyEvidenceMergeCandidate(previous, info.Size(), d.GetSegmentPath(segments[index]), segments[index])
}

// RewriteConsumerHistory accepts only exact ordinary records from a semantic
// certificate. The controller owns cluster activation, compatibility and commit
// fences; the partition owns visibility exclusion. The ordinary key compactor
// remains forbidden on distributed internal metadata.
func (d *DiskHandler) RewriteConsumerHistory(ctx context.Context, segment ConsumerHistorySegment, removed []types.Message) (result CompactionResult, err error) {
	fingerprints := make([]types.ConsumerHistoryRemoval, 0, len(removed))
	for _, message := range removed {
		fingerprint, err := types.NewConsumerHistoryRemoval(message)
		if err != nil {
			return result, err
		}
		fingerprints = append(fingerprints, fingerprint)
	}
	return d.rewriteConsumerHistory(ctx, segment, fingerprints, nil)
}

// ConsumerHistoryRemovalCertificate is a detached coordinator proof, validated
// under the live FSM fence immediately before installation. The ordinary API
// above continues to reject every physical transaction frame.
type ConsumerHistoryRemovalCertificate interface {
	Removals() []types.ConsumerHistoryRemoval
	PermitsTransactionRemoval(types.Message) bool
}

func (d *DiskHandler) RewriteCertifiedConsumerHistory(ctx context.Context, segment ConsumerHistorySegment, certificate ConsumerHistoryRemovalCertificate) (CompactionResult, error) {
	if certificate == nil {
		return CompactionResult{}, fmt.Errorf("missing consumer history certificate")
	}
	return d.rewriteConsumerHistoryWithEvidence(ctx, segment, certificate.Removals(), certificate.PermitsTransactionRemoval, true)
}

func (d *DiskHandler) rewriteConsumerHistory(ctx context.Context, segment ConsumerHistorySegment, removed []types.ConsumerHistoryRemoval, permitTransaction func(types.Message) bool) (CompactionResult, error) {
	return d.rewriteConsumerHistoryWithEvidence(ctx, segment, removed, permitTransaction, false)
}

func (d *DiskHandler) rewriteConsumerHistoryWithEvidence(ctx context.Context, segment ConsumerHistorySegment, removed []types.ConsumerHistoryRemoval, permitTransaction func(types.Message) bool, preserveEvidence bool) (result CompactionResult, err error) {
	if segment.owner != d || segment.first >= segment.end {
		return result, ErrStaleContentGeneration
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if preserveEvidence {
		// Certified publication is entered through the exclusive live path.
		// A busy disk invalidates this attempt before any file changes.
		if !d.maintenanceMu.TryLock() {
			return result, errHistoryMaintenanceBusy
		}
		defer d.maintenanceMu.Unlock()
	} else {
		unlock, lockErr := lockProofContext(ctx, &d.maintenanceMu)
		if lockErr != nil {
			return result, lockErr
		}
		defer unlock()
	}
	if err = d.CheckContentGenerationContext(ctx, segment.generation); err != nil {
		return result, err
	}
	if atomic.LoadInt32(&d.activeReaders) > 0 {
		return result, errCompactionReadersActive
	}
	remove := make(map[uint64]types.ConsumerHistoryRemoval, len(removed))
	for _, m := range removed {
		if m.Offset < segment.first || m.Offset >= segment.end {
			return result, fmt.Errorf("invalid history removal range")
		}
		if _, exists := remove[m.Offset]; exists {
			return result, fmt.Errorf("duplicate history removal")
		}
		remove[m.Offset] = m
	}
	info, err := os.Stat(d.GetSegmentPath(segment.first))
	if err != nil {
		return result, err
	}
	if len(remove) == 0 {
		result.SkippedReason = "no_superseded_records"
		if info.Size() == 0 {
			err = d.pruneEmptyConsumerHistorySegment(segment.first, nil)
		}
		return result, err
	}
	gaps := d.segmentAllowsOffsetGaps(segment.first, info.Size())
	var evidence []historyDigest
	if preserveEvidence && gaps {
		evidence, err = readOptionalHistoryDigests(historyDigestPath(d.GetSegmentPath(segment.first), info.Size()))
		if err != nil {
			return result, err
		}
	}
	preserveEvidence = preserveEvidence && len(remove) <= maxHistoryDigestEntries-len(evidence)
	matched := 0
	err = scanCompactionSegmentContext(ctx, d.GetSegmentPath(segment.first), segment.first, false, gaps, func(frame compactionFrame) error {
		result.RecordsScanned++
		if m, ok := remove[frame.message.Offset]; ok {
			original := retainedMessage(frame.message)
			if original.Key == "" && original.TransactionMarker == types.TransactionMarkerNone {
				return fmt.Errorf("invalid history removal frame")
			}
			digest, err := types.ConsumerHistoryDigest(original)
			if err != nil {
				return err
			}
			if digest != m.Digest || m.TransactionalID != original.TransactionalID || m.Epoch != original.Epoch || m.TransactionMarker != original.TransactionMarker {
				return fmt.Errorf("history removal does not match original frame")
			}
			if hasTransactionMetadata(frame.message) && (permitTransaction == nil || !permitTransaction(original)) {
				return fmt.Errorf("history transaction removal lacks retirement certificate")
			}
			if preserveEvidence {
				digest, err := historyRecordDigest(frame.message)
				if err != nil {
					return err
				}
				evidence = append(evidence, historyDigest{offset: frame.message.Offset, digest: digest})
			}
			matched++
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	if matched != len(remove) {
		return result, fmt.Errorf("history removal references missing records")
	}
	if preserveEvidence {
		sort.Slice(evidence, func(i, j int) bool { return evidence[i].offset < evidence[j].offset })
	} else {
		evidence = nil
	}
	result.SegmentsScanned = 1
	result.RecordsRemoved, result.BytesBefore, result.BytesAfter, err = d.rewriteClosedSegmentWithEvidence(segment.first, gaps, func(m types.DiskMessage) bool { _, ok := remove[m.Offset]; return ok }, func(stage string) error {
		return consumerHistoryRewriteStage(ctx, stage)
	}, evidence)
	if result.RecordsRemoved > 0 {
		result.SegmentsRewritten = 1
	}
	if err == nil && result.BytesAfter == 0 {
		err = d.pruneEmptyConsumerHistorySegment(segment.first, nil)
	}
	return result, err
}

// Cancellation is safe only while replacement files are still private. Once
// generation invalidation starts authoritative publication, finish all durable
// stages. Real storage failures still fence writes in rewriteClosedSegment.
// A maintenance deadline must not leave a healthy handler unavailable until
// restart, or publish a log without its matching index.
func consumerHistoryRewriteStage(ctx context.Context, stage string) error {
	switch stage {
	case "written", "log_synced", "index_synced", "marker_synced":
		return ctx.Err()
	default:
		return nil
	}
}

// Keep the first segment as the logical start anchor. Empty interior segments
// carry no state; deleting them bounds file count as well as retained bytes.
// The existing durable deletion protocol is restartable at every rename.
func (d *DiskHandler) pruneEmptyConsumerHistorySegment(segment uint64, afterStage func(string) error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.segments) == 0 || segment == d.segments[0] || segment == d.CurrentSegment {
		return nil
	}
	info, err := os.Stat(d.GetSegmentPath(segment))
	if err != nil {
		return err
	}
	if info.Size() != 0 {
		return fmt.Errorf("refusing to prune nonempty history segment")
	}
	// Removing an interior base extends the preceding segment's logical end.
	// Publish its gap evidence before deleting this empty segment, otherwise
	// strict startup/bootstrap scanning would see an unmarked trailing gap.
	index := sort.Search(len(d.segments), func(i int) bool { return d.segments[i] >= segment })
	if index == 0 || index >= len(d.segments) || d.segments[index] != segment {
		return ErrStaleContentGeneration
	}
	previous := d.segments[index-1]
	previousPath := d.GetSegmentPath(previous)
	previousInfo, err := os.Stat(previousPath)
	if err != nil {
		return err
	}
	if !d.segmentAllowsOffsetGaps(previous, previousInfo.Size()) {
		next := previous
		if err := scanCompactionSegment(previousPath, previous, false, false, func(frame compactionFrame) error {
			next = frame.message.Offset + 1
			return nil
		}); err != nil {
			return err
		}
		if next != segment {
			return fmt.Errorf("refusing to certify preexisting trailing gap")
		}
		if err := d.advanceContentGenerationLocked(); err != nil {
			return err
		}
		if err := writeCompactionMarker(previousPath, previousInfo.Size(), false); err != nil {
			return d.markWriteUnavailable(err)
		}
		d.recordCompactedSegment(previous, previousInfo.Size())
	}
	// Commit evidence for the enlarged range before deleting its old boundary.
	// If interrupted here, both segments can still prove their original ranges.
	merged, err := mergePrunedHistoryDigests(previousPath, previousInfo.Size(), d.GetSegmentPath(segment), segment)
	if err != nil {
		return err
	}
	if !merged {
		return nil
	}
	if afterStage != nil {
		if err := afterStage("predecessor_gap_synced"); err != nil {
			return err
		}
	}
	if err := d.markAsDeletedLocked(d.GetSegmentPath(segment)); err != nil {
		return err
	}
	if afterStage != nil {
		return afterStage("empty_segment_deleted")
	}
	return nil
}
