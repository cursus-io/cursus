package topic

import (
	"context"
	"fmt"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
)

// PartitionReadView is valid only within its callback. The callback must finish
// local work and detach results before network, Raft or append callbacks.
// Acquire this view BEFORE event-source cache/index locks. Never call public
// Partition read wrappers from inside a view; they acquire a new read lock.
type PartitionReadView struct {
	snapshotCut         *SnapshotReadCut
	replicaIndexWitness *ReplicaRequestWitness
	p                   *Partition
	active              bool
	generation          uint64
	offline             bool
	end                 uint64
	consumerHistoryScan bool
}

// UseConsumerHistoryScanCache changes only this callback's raw/metadata reads.
// Foreground views, active segments and offline snapshot readers keep their
// ordinary cache behavior. It does not alter any visibility or recovery fence.
func (v *PartitionReadView) UseConsumerHistoryScanCache() error {
	if err := v.check(); err != nil {
		return err
	}
	if v.offline || v.snapshotCut != nil || v.p.topic != config.ConsumerOffsetsTopicName {
		return fmt.Errorf("maintenance cache policy requires a live consumer history view")
	}
	v.consumerHistoryScan = true
	return nil
}

func (p *Partition) WithReadView(fn func(*PartitionReadView) error) error {
	p.visibilityMu.RLock()
	defer p.visibilityMu.RUnlock()
	if p.BootstrapPending() {
		return ErrBootstrapPending
	}
	return p.withReadViewLocked(false, 0, fn)
}

func (p *Partition) WithReadViewContext(ctx context.Context, fn func(*PartitionReadView) error) error {
	if err := p.visibilityMu.RLockContext(ctx); err != nil {
		return err
	}
	defer p.visibilityMu.RUnlock()
	if p.BootstrapPending() {
		return ErrBootstrapPending
	}
	return p.withReadViewLocked(false, 0, fn)
}
func (p *Partition) withReadViewLocked(offline bool, end uint64, fn func(*PartitionReadView) error) error {
	v := &PartitionReadView{p: p, active: true, generation: p.visibilityGeneration, offline: offline, end: end}
	defer func() { v.active = false }()
	return fn(v)
}
func (v *PartitionReadView) check() error {
	if v == nil || !v.active {
		return fmt.Errorf("partition read view has expired")
	}
	return nil
}

// ValidateIdentity checks callback lifetime and the partition whose exclusion
// protects a caller's derived caches, without reading or advancing any tail.
func (v *PartitionReadView) ValidateIdentity(name string, partition int) error {
	if err := v.check(); err != nil {
		return err
	}
	if v.p.topic != name || v.p.id != partition {
		return fmt.Errorf("partition read view identity mismatch")
	}
	return nil
}

// ValidateBootstrapSource requires the exclusive source callback and its lifecycle.
func (v *PartitionReadView) ValidateBootstrapSource(name string, partition int, lifecycle uint64) error {
	return v.validateBootstrap(name, partition, lifecycle, false)
}

// ValidateBootstrapRecovery requires the exclusive pending recovery callback.
func (v *PartitionReadView) ValidateBootstrapRecovery(name string, partition int, lifecycle uint64) error {
	return v.validateBootstrap(name, partition, lifecycle, true)
}

func (v *PartitionReadView) validateBootstrap(name string, partition int, lifecycle uint64, pending bool) error {
	if err := v.ValidateIdentity(name, partition); err != nil {
		return err
	}
	if v.snapshotCut != nil || !v.offline || v.replicaIndexWitness != nil || v.p.BootstrapPending() != pending {
		return fmt.Errorf("bootstrap operation requires its exclusive callback view")
	}
	v.p.recoveryMu.RLock()
	defer v.p.recoveryMu.RUnlock()
	if v.p.bootstrapDefinitionKnown && v.p.bootstrapLifecycle != lifecycle {
		return fmt.Errorf("bootstrap view lifecycle mismatch")
	}
	return nil
}

func (v *PartitionReadView) Generation() uint64 {
	if v.check() != nil {
		return 0
	}
	return v.generation
}
func (v *PartitionReadView) FirstOffset() uint64 {
	if v.check() != nil {
		return 0
	}
	if v.snapshotCut != nil {
		return v.snapshotCut.anchor
	}
	return v.p.firstOffset()
}
func (v *PartitionReadView) CommittedEnd() uint64 {
	if v.check() != nil {
		return 0
	}
	if v.snapshotCut != nil {
		return v.snapshotCut.end
	}
	if v.offline {
		return v.end
	}
	return min(v.p.GetHWM(), v.p.dh.GetFlushedOffset())
}
func (v *PartitionReadView) LastStableOffset() uint64 {
	if v.check() != nil {
		return 0
	}
	if v.snapshotCut != nil {
		return v.snapshotCut.stable
	}
	if !v.offline {
		offset, _ := v.p.lastStableOffset(false)
		return offset
	}
	p := v.p
	p.txnMarkerMu.Lock()
	defer p.txnMarkerMu.Unlock()
	return firstUnresolvedOpenOffset(v.end, p.txnRetentionFloor, p.txnOpenOffsets, p.txnMarkers, p.txnResolver)
}

// CheckedLastStableOffset never treats a fenced live partition as an empty log.
func (v *PartitionReadView) CheckedLastStableOffset() (uint64, error) {
	if err := v.check(); err != nil {
		return 0, err
	}
	if v.offline || v.snapshotCut != nil {
		return v.LastStableOffset(), nil
	}
	return v.p.lastStableOffset(true)
}
func (v *PartitionReadView) ReadMessages(offset uint64, max int) ([]types.Message, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	if v.snapshotCut != nil {
		page, err := v.snapshotCut.ReadRawPage(v.snapshotCut.ctx, offset, max, 0, true)
		return page.Messages, err
	}
	var records []types.Message
	var err error
	if v.consumerHistoryScan {
		records, _, err = v.p.readMessagesForMaintenance(offset, max, 1<<20, true)
	} else {
		records, err = v.p.readMessages(offset, max)
	}
	if v.offline {
		for i, m := range records {
			if m.Offset >= v.end {
				return records[:i], err
			}
		}
	}
	return records, err
}
func (v *PartitionReadView) ReadMessagesBounded(offset uint64, max, maxBytes int, oversized bool) ([]types.Message, int, error) {
	if err := v.check(); err != nil {
		return nil, 0, err
	}
	if v.snapshotCut != nil {
		page, err := v.snapshotCut.ReadRawPage(v.snapshotCut.ctx, offset, max, maxBytes, oversized)
		return page.Messages, page.DecodedBytes, err
	}
	read := v.p.readMessagesBounded
	if v.consumerHistoryScan {
		read = v.p.readMessagesForMaintenance
	}
	records, n, err := read(offset, max, maxBytes, oversized)
	if v.offline {
		for i, m := range records {
			if m.Offset >= v.end {
				return records[:i], n, err
			}
		}
	}
	return records, n, err
}
func (v *PartitionReadView) ReadCommittedPage(offset uint64, max, maxBytes int, oversized bool) ([]types.Message, int, uint64, error) {
	if err := v.check(); err != nil {
		return nil, 0, offset, err
	}
	if v.snapshotCut != nil {
		return v.snapshotCut.ReadVisiblePage(v.snapshotCut.ctx, offset, max, maxBytes, oversized)
	}
	if !v.offline {
		return v.p.readCommittedPage(offset, max, maxBytes, oversized)
	}
	if offset < v.FirstOffset() {
		return nil, 0, offset, &types.OffsetOutOfRangeError{Requested: offset, Earliest: v.FirstOffset(), Latest: v.end}
	}
	return v.p.readVisibleCommittedBounded(offset, max, maxBytes, oversized, v.end, v.end)
}
func (v *PartitionReadView) ReadCommittedRange(offset, end uint64, max int) ([]types.Message, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	if v.snapshotCut != nil {
		messages, _, _, err := v.snapshotCut.readVisiblePageThrough(v.snapshotCut.ctx, offset, min(end, v.snapshotCut.stable), max, 0, true)
		return messages, err
	}
	if !v.offline {
		return v.p.readCommittedRange(offset, end, max)
	}
	return v.p.readVisibleCommitted(offset, max, v.end, min(end, v.end))
}

// ReadCommittedMetadata scans the full committed boundary, including metadata
// after an independent unresolved transaction. Unlike ReadCommittedPage it is
// not capped at LSO. Transaction records still require committed visibility.
func (v *PartitionReadView) ReadCommittedMetadata(offset uint64, max int) ([]types.Message, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	return v.ReadCommittedMetadataThrough(offset, v.CommittedEnd(), max)
}

// ReadCommittedMetadataThrough freezes BOTH the scan and transaction-marker
// visibility boundary. Repeated pages can use one captured end even if normal
// HWM advances; a marker beyond that end cannot make an earlier record visible.
func (v *PartitionReadView) ReadCommittedMetadataThrough(offset, end uint64, max int) ([]types.Message, error) {
	messages, _, _, _, _, err := v.readCommittedMetadataWindow(offset, end, end, max, 0, 0)
	return messages, err
}

// ReadCommittedMetadataPageThrough bounds the raw scan before visibility
// filtering. The returned cursor advances even when every record is invisible.
// The caller may release this view and resume at that cursor in a new view.
func (v *PartitionReadView) ReadCommittedMetadataPageThrough(offset, end uint64, maxVisible, maxScanRecords, maxScanBytes int) ([]types.Message, uint64, int, int, int, error) {
	if maxVisible <= 0 || maxScanRecords <= 0 || maxScanBytes <= 0 {
		return nil, offset, 0, 0, 0, fmt.Errorf("metadata scan page requires positive limits")
	}
	// Compacted offsets are sparse. Limit decoded physical records, not the
	// distance between logical offsets: a read in a hole can return a later
	// retained record immediately. Repeated logical windows would decode the
	// same later record throughout the hole.
	messages, decodedBytes, scannedRecords, payloadBytes, next, err := v.readCommittedMetadataWindow(offset, end, end, min(maxVisible, maxScanRecords), maxScanBytes, maxScanRecords)
	if err == nil && next == offset && offset < end {
		next = end
	}
	return messages, next, scannedRecords, payloadBytes, decodedBytes, err
}

func (v *PartitionReadView) readCommittedMetadataWindow(offset, scanEnd, end uint64, max, maxBytes, maxScanRecords int) ([]types.Message, int, int, int, uint64, error) {
	if err := v.check(); err != nil {
		return nil, 0, 0, 0, offset, err
	}
	if v.snapshotCut != nil {
		return nil, 0, 0, 0, offset, fmt.Errorf("snapshot cut views do not support committed metadata scans")
	}
	if !v.offline {
		if err := v.p.RecoveryError(); err != nil {
			return nil, 0, 0, 0, offset, err
		}
		if err := v.p.hwmReadinessError(); err != nil {
			return nil, 0, 0, 0, offset, err
		}
	}
	if scanEnd > end || end > v.CommittedEnd() {
		return nil, 0, 0, 0, offset, fmt.Errorf("metadata end exceeds committed read view")
	}
	if offset < v.FirstOffset() {
		return nil, 0, 0, 0, offset, &types.OffsetOutOfRangeError{Requested: offset, Earliest: v.FirstOffset(), Latest: end}
	}
	if max <= 0 {
		return nil, 0, 0, 0, offset, nil
	}
	v.p.txnMarkerMu.RLock()
	defer v.p.txnMarkerMu.RUnlock()
	read := v.p.readMessagesBounded
	if v.consumerHistoryScan {
		read = v.p.readMessagesForMaintenance
	}
	return v.p.readCommittedScanRangeUsing(offset, scanEnd, end, max, maxBytes, maxScanRecords, true, v.p.txnMarkers, v.p.txnResolver, read)
}
func (v *PartitionReadView) OffsetRange() (PartitionOffsetRange, error) {
	if err := v.check(); err != nil {
		return PartitionOffsetRange{}, err
	}
	if v.snapshotCut != nil {
		return PartitionOffsetRange{Earliest: v.snapshotCut.anchor, Latest: v.snapshotCut.end, LEO: v.snapshotCut.end, HWM: v.snapshotCut.end}, nil
	}
	if v.offline {
		return PartitionOffsetRange{Earliest: v.FirstOffset(), Latest: v.end, LEO: v.end, HWM: v.end}, nil
	}
	return v.p.liveOffsetRange()
}

// The caller holds visibilityMu. Reconciliation can still fence the replica
// while storage is supplying the flushed end or retention floor.
func (p *Partition) liveOffsetRange() (PartitionOffsetRange, error) {
	if err := p.RecoveryError(); err != nil {
		return PartitionOffsetRange{}, err
	}
	// Snapshot replay stages an older HWM until Raft catches up. Capture
	// readiness and HWM together so a staged value cannot become a reset point.
	p.mu.RLock()
	hwm, replaying, err := p.HWM, p.snapshotRecovery, p.hwmReadinessErrorLocked()
	p.mu.RUnlock()
	if err != nil {
		return PartitionOffsetRange{}, err
	}
	if replaying {
		return PartitionOffsetRange{}, types.ErrCommittedHWMUnavailable
	}
	r := p.offsetRange(hwm)
	if p.SnapshotRecoveryPending() {
		return PartitionOffsetRange{}, types.ErrCommittedHWMUnavailable
	}
	if err := p.RecoveryError(); err != nil {
		return PartitionOffsetRange{}, err
	}
	return r, nil
}

func (p *Partition) ReadMessages(offset uint64, max int) (out []types.Message, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error { out, err = v.ReadMessages(offset, max); return err })
	return
}
func (p *Partition) ReadMessagesBounded(offset uint64, max, maxBytes int, oversized bool) (out []types.Message, n int, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error {
		out, n, err = v.ReadMessagesBounded(offset, max, maxBytes, oversized)
		return err
	})
	return
}
func (p *Partition) ReadCommittedPage(offset uint64, max, maxBytes int, oversized bool) (out []types.Message, n int, next uint64, err error) {
	next = offset
	err = p.WithReadView(func(v *PartitionReadView) error {
		out, n, next, err = v.ReadCommittedPage(offset, max, maxBytes, oversized)
		return err
	})
	return
}
func (p *Partition) ReadCommittedRange(offset, end uint64, max int) (out []types.Message, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error { out, err = v.ReadCommittedRange(offset, end, max); return err })
	return
}
func (p *Partition) readCommittedMetadata(offset uint64, max int) (out []types.Message, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error { out, err = v.ReadCommittedMetadata(offset, max); return err })
	return
}
func (p *Partition) ProducerSequenceOffset(id string, epoch int64, seq uint64) (offset uint64, found bool, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error {
		offset, found, err = p.producerSequenceOffset(id, epoch, seq)
		return err
	})
	return
}
func (p *Partition) LastStableOffset() (offset uint64) {
	_ = p.WithReadView(func(v *PartitionReadView) error { offset = v.LastStableOffset(); return nil })
	return
}
func (p *Partition) ReadOffsetRange() (out PartitionOffsetRange, err error) {
	err = p.WithReadView(func(v *PartitionReadView) error { out, err = v.OffsetRange(); return err })
	return
}

// FirstOffset and OffsetRange retain the legacy non-error signatures. New
// callers should use ReadOffsetRange or a view to distinguish unavailable state.
func (p *Partition) FirstOffset() (offset uint64) {
	_ = p.WithReadView(func(v *PartitionReadView) error { offset = v.FirstOffset(); return nil })
	return
}
func (p *Partition) OffsetRange() PartitionOffsetRange {
	out, _ := p.ReadOffsetRange()
	return out
}
