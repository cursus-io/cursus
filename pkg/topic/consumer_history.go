package topic

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
)

// ErrConsumerHistoryBusy guarantees installation has not started. A replication
// mutation can hold the partition gate while waiting for Raft apply, so history
// publication must never wait for it under the caller's FSM transition fence.
var ErrConsumerHistoryBusy = errors.New("consumer history partition busy")

// ConsumerHistoryVisibility identifies process-local transaction visibility.
// The durable log identity and committed bounds must be checked independently.
// It only supports skipping maintenance; it never authorizes a rewrite.
type ConsumerHistoryVisibility struct {
	partition                     *Partition
	visibility, binding, evidence uint64
	decision                      uint64
}

func (v *PartitionReadView) ConsumerHistoryVisibility() (ConsumerHistoryVisibility, bool) {
	if v.check() != nil || v.offline || v.snapshotCut != nil {
		return ConsumerHistoryVisibility{}, false
	}
	p := v.p
	p.txnMarkerMu.RLock()
	binding, evidence, resolver := p.txnResolverRevision, p.txnEvidenceRevision, p.txnResolver
	p.txnMarkerMu.RUnlock()
	if binding == math.MaxUint64 || evidence == math.MaxUint64 {
		return ConsumerHistoryVisibility{}, false
	}
	var decision uint64
	if resolver != nil {
		r, ok := resolver.(transactionDecisionGenerationResolver)
		if !ok {
			return ConsumerHistoryVisibility{}, false
		}
		decision, ok = r.CaptureTransactionDecisionGeneration()
		if !ok {
			return ConsumerHistoryVisibility{}, false
		}
	}
	p.txnMarkerMu.RLock()
	unchanged := binding == p.txnResolverRevision && evidence == p.txnEvidenceRevision
	p.txnMarkerMu.RUnlock()
	return ConsumerHistoryVisibility{p, v.generation, binding, evidence, decision}, unchanged
}

// TryCheckConsumerHistoryVisibility rejects a changed committed boundary or
// local transaction witness without waiting on partition or transaction I/O.
func (p *Partition) TryCheckConsumerHistoryVisibility(expected ConsumerHistoryVisibility, end uint64, exactEnd bool) bool {
	if expected.partition != p || !p.visibilityMu.TryRLock() {
		return false
	}
	defer p.visibilityMu.RUnlock()
	if !p.mu.TryRLock() {
		return false
	}
	defer p.mu.RUnlock()
	leo := p.LEO.Load()
	if p.closed || p.HWM != end || leo < end || exactEnd && leo != end || p.visibilityGeneration != expected.visibility {
		return false
	}
	if !p.recoveryMu.TryRLock() {
		return false
	}
	defer p.recoveryMu.RUnlock()
	if p.snapshotRecovery || p.recoveryErr != nil || p.txnRecoveryErr != nil || p.producerRecoveryErr != nil || p.reconciliationErr != nil || p.bootstrapErrorLocked() != nil || p.rollbackErrorLocked() != nil {
		return false
	}
	if !p.txnMarkerMu.TryRLock() {
		return false
	}
	defer p.txnMarkerMu.RUnlock()
	if p.txnResolverRevision != expected.binding || p.txnEvidenceRevision != expected.evidence {
		return false
	}
	if p.txnResolver == nil {
		return expected.decision == 0
	}
	resolver, ok := p.txnResolver.(interface{ TryCaptureTransactionDecisionGeneration() (uint64, bool) })
	if !ok {
		return false
	}
	decision, ok := resolver.TryCaptureTransactionDecisionGeneration()
	return ok && decision == expected.decision
}

type consumerHistoryStorage interface {
	ConsumerHistorySegments(context.Context, uint64) ([]disk.ConsumerHistorySegment, error)
	RefreshConsumerHistorySegment(context.Context, disk.ConsumerHistorySegment) (disk.ConsumerHistorySegment, error)
	RewriteCertifiedConsumerHistory(context.Context, disk.ConsumerHistorySegment, disk.ConsumerHistoryRemovalCertificate) (disk.CompactionResult, error)
}

func (v *PartitionReadView) RefreshConsumerHistorySegment(ctx context.Context, old disk.ConsumerHistorySegment) (disk.ConsumerHistorySegment, error) {
	if err := v.check(); err != nil {
		return disk.ConsumerHistorySegment{}, err
	}
	s, ok := v.p.dh.(consumerHistoryStorage)
	if !ok {
		return disk.ConsumerHistorySegment{}, fmt.Errorf("storage lacks checked consumer history rewrite")
	}
	return s.RefreshConsumerHistorySegment(ctx, old)
}

func (v *PartitionReadView) ConsumerHistorySegments(ctx context.Context, end uint64) ([]disk.ConsumerHistorySegment, error) {
	if err := v.check(); err != nil {
		return nil, err
	}
	if v.offline || v.snapshotCut != nil || end > v.CommittedEnd() || v.p.topic != config.ConsumerOffsetsTopicName {
		return nil, fmt.Errorf("consumer history requires ordinary committed offsets view")
	}
	s, ok := v.p.dh.(consumerHistoryStorage)
	if !ok {
		return nil, fmt.Errorf("storage lacks checked consumer history rewrite")
	}
	return s.ConsumerHistorySegments(ctx, end)
}

// WithConsumerHistoryInstallation excludes readers/bootstrap/rollback across
// validation and publication. It removes certified retired transaction evidence
// without changing HWM, LEO, producer fences or consumer membership. Caller holds
// lifecycle/FSM and consumer fences.
func (p *Partition) WithConsumerHistoryInstallation(ctx context.Context, fn func(*PartitionReadView, func(disk.ConsumerHistorySegment, disk.ConsumerHistoryRemovalCertificate) (disk.CompactionResult, error)) error) error {
	if p.topic != config.ConsumerOffsetsTopicName {
		return fmt.Errorf("not consumer metadata")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !p.reconcileMu.TryLock() {
		return ErrConsumerHistoryBusy
	}
	defer p.reconcileMu.Unlock()
	if !p.visibilityMu.TryLock() {
		return ErrConsumerHistoryBusy
	}
	defer p.visibilityMu.Unlock()
	if p.BootstrapPending() || p.SnapshotRecoveryPending() || !p.HWMKnown() {
		return fmt.Errorf("consumer history partition recovery pending")
	}
	if err := p.RecoveryError(); err != nil {
		return err
	}
	s, ok := p.dh.(consumerHistoryStorage)
	if !ok {
		return fmt.Errorf("storage lacks checked consumer history rewrite")
	}
	return p.withReadViewLocked(false, 0, func(v *PartitionReadView) error {
		used := false
		return fn(v, func(segment disk.ConsumerHistorySegment, certificate disk.ConsumerHistoryRemovalCertificate) (disk.CompactionResult, error) {
			if used || !v.active {
				return disk.CompactionResult{}, fmt.Errorf("history installer is single use")
			}
			used = true
			_, end := segment.Range()
			if end > v.CommittedEnd() {
				return disk.CompactionResult{}, fmt.Errorf("history exceeds committed cut")
			}
			result, err := s.RewriteCertifiedConsumerHistory(ctx, segment, certificate)
			// Even a failed publication may invalidate the durable generation.
			p.visibilityGeneration++
			if err == nil {
				p.txnMarkerMu.Lock()
				for _, removal := range certificate.Removals() {
					key := transactionMarkerKey{transactionalID: removal.TransactionalID, epoch: removal.Epoch}
					if marker, ok := p.txnMarkers[key]; ok && removal.TransactionMarker != "" && marker.offset == removal.Offset {
						delete(p.txnMarkers, key)
						delete(p.txnOpenOffsets, key)
					}
				}
				p.advanceTransactionEvidenceRevisionLocked()
				p.txnMarkerMu.Unlock()
			}
			return result, err
		})
	})
}
