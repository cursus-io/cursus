package topic

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/cursus-io/cursus/pkg/types"
)

// committedEventIDIndex is disposable: the committed retained log is the only
// source of truth. A new Partition rebuilds it lazily, without a format change
// or a new durability dependency. Entries cover exactly [first, next).
type committedEventIDIndex struct {
	mu         sync.Mutex
	ids        map[string]uint64
	first      uint64
	next       uint64
	generation uint64
}

// CommittedEventIDExists checks identity in the stable retained prefix of an
// aggregate replay stream, which prohibits compaction and transactional writes.
// Ordinary appends cannot rewrite its indexed prefix. Callers must serialize
// check-and-append for a partition and retain their replication
// mutation fence until the write outcome is resolved. The cache mutex alone
// does not reserve an ID for a future append.
func (p *Partition) CommittedEventIDExists(eventID string) (exists bool, err error) {
	err = p.WithReadView(func(view *PartitionReadView) error {
		exists, err = view.CommittedEventIDExists(eventID)
		return err
	})
	return
}

// CommittedEventIDExists reuses the caller's visibility fence, without acquiring
// a recursive read lock behind a pending replacement writer.
func (view *PartitionReadView) CommittedEventIDExists(eventID string) (bool, error) {
	_, exists, err := view.committedEventIDOffset(context.Background(), eventID, view.LastStableOffset())
	return exists, err
}

func (view *PartitionReadView) committedEventIDOffset(ctx context.Context, eventID string, limit uint64) (offset uint64, exists bool, err error) {
	if err := view.check(); err != nil {
		return 0, false, err
	}
	if view.offline {
		return 0, false, fmt.Errorf("event ID lookup requires a live read view")
	}
	p := view.p
	idx := &p.eventIDs
	idx.mu.Lock()
	defer idx.mu.Unlock()
	defer func() {
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			// Discard an unreadable prefix. Cancellation between complete
			// pages can resume from the last scanned offset on the next lookup.
			idx.ids = nil
		}
	}()
	if err = p.RecoveryError(); err != nil {
		return 0, false, err
	}
	if err = p.hwmReadinessError(); err != nil {
		return 0, false, err
	}
	generation := p.eventIDGeneration.Load()
	first := view.FirstOffset()
	if first > limit {
		return 0, false, fmt.Errorf("event ID retention floor %d exceeds stable tail %d", first, limit)
	}
	if idx.ids == nil || idx.generation != generation || idx.first != first || idx.next > limit {
		idx.ids = make(map[string]uint64)
		idx.first, idx.next, idx.generation = first, first, generation
	}
	for idx.next < limit {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		// Match the committed reader's storage batch size, avoiding repeated
		// decoding of overlapping 1024-record batches for 256-record pages.
		messages, _, next, readErr := view.ReadCommittedPage(idx.next, 1024, 4<<20, true)
		if readErr != nil {
			return 0, false, readErr
		}
		if next <= idx.next {
			return 0, false, fmt.Errorf("event ID scan made no progress at offset %d", idx.next)
		}
		for _, msg := range messages {
			if msg.Offset >= limit {
				break
			}
			if msg.EventID != "" {
				idx.ids[msg.EventID] = msg.Offset
			}
		}
		idx.next = min(next, limit)
	}
	if p.eventIDGeneration.Load() != generation || view.FirstOffset() != first || view.LastStableOffset() < limit {
		return 0, false, fmt.Errorf("committed event ID history changed during scan")
	}
	if err = p.RecoveryError(); err != nil {
		return 0, false, err
	}
	if err = p.hwmReadinessError(); err != nil {
		return 0, false, err
	}
	offset, exists = idx.ids[eventID]
	return offset, exists, nil
}

// FindPublishEvent finds a committed event or a matching, unresolved record.
// Its caller must hold the partition write fence until the decision is applied.
func (p *Partition) FindPublishEvent(ctx context.Context, eventID string) (message *types.Message, committed bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	err = p.WithReadView(func(view *PartitionReadView) error {
		stable, err := view.CheckedLastStableOffset()
		if err != nil {
			return err
		}
		offset, found, err := view.committedEventIDOffset(ctx, eventID, stable)
		if err != nil {
			return err
		}
		if found {
			records, err := view.ReadCommittedRange(offset, offset+1, 1)
			if err != nil {
				return err
			}
			if len(records) != 1 || records[0].Offset != offset || records[0].EventID != eventID {
				// A compaction pass may remove a retained record without
				// changing the partition's earliest offset. Rebuild on retry.
				p.eventIDs.mu.Lock()
				p.eventIDs.ids = nil
				p.eventIDs.mu.Unlock()
				return fmt.Errorf("committed event ID record is no longer readable")
			}
			message, committed = &records[0], true
			return nil
		}

		// An ID in the unresolved tail belongs to its current writer until the
		// transaction or replication outcome is known. Never infer absence from LSO.
		end, committedEnd := p.NextOffset(), view.CommittedEnd()
		for offset := stable; offset < end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			records, _, err := view.ReadMessagesBounded(offset, 256, 4<<20, true)
			if err != nil {
				return err
			}
			if len(records) == 0 || records[len(records)-1].Offset < offset {
				return fmt.Errorf("unresolved event ID scan made no progress")
			}
			for _, record := range records {
				if record.Offset < end && record.EventID == eventID && !p.publishEventAborted(record, committedEnd) {
					message = &record
					return nil
				}
			}
			offset = records[len(records)-1].Offset + 1
		}
		return nil
	})
	return message, committed, err
}

func (p *Partition) publishEventAborted(record types.Message, committedEnd uint64) bool {
	if record.TransactionalID == "" || record.Offset >= committedEnd {
		return false
	}
	if record.TransactionState == types.TransactionStateAborted {
		return true
	}
	p.txnMarkerMu.RLock()
	defer p.txnMarkerMu.RUnlock()
	key := messageTransactionMarkerKey(record)
	marker, ok := p.txnMarkers[key]
	return ok && marker.marker == types.TransactionMarkerAbort &&
		marker.offset > record.Offset && marker.offset < committedEnd &&
		transactionDecisionMatchesMarker(key, marker, p.txnResolver)
}
