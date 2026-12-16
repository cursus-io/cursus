package coordinator

import (
	"fmt"
	"sort"

	"github.com/cursus-io/cursus/pkg/types"
)

// A committed later intent is a durable epoch witness. Processing-v1 INIT holds
// the per-ID state lock through TXN_SYNC and forbids reinitialization before
// reservation release/offset materialization. SEND_OFFSETS holds that same lock.
// Thus a later physical committed intent can fence an older PROCESSING terminal
// epoch. A manager snapshot cannot: INIT mutates it BEFORE Raft acknowledgement.
type consumerHistoryTransactionFence struct {
	producer string
	epoch    int64
	offset   uint64
}

type historyTransactionKey struct {
	id    string
	epoch int64
}

type historyTransaction struct {
	intents []historyTransactionIntent
	markers []historyTransactionControl
}

type historyTransactionIntent struct {
	removal          types.ConsumerHistoryRemoval
	producer         string
	coordinatorEpoch int64
	valid            bool
}

type historyTransactionControl struct {
	removal          types.ConsumerHistoryRemoval
	producer         string
	marker           string
	coordinatorEpoch int64
}

func newHistoryTransactionIntent(m types.Message) (historyTransactionIntent, error) {
	removal, err := types.NewConsumerHistoryRemoval(m)
	if err != nil {
		return historyTransactionIntent{}, err
	}
	record, versioned, decodeErr := decodeConsumerMetadataRecord(m.Payload)
	valid := decodeErr == nil && versioned && record.Version == ConsumerMetadataRecordVersionTransactionHistory &&
		record.CoordinatorEpoch > 0 && m.TransactionState == types.TransactionStateOpen && m.Key == consumerMetadataRecordKey(record)
	return historyTransactionIntent{removal, m.ProducerID, record.CoordinatorEpoch, valid}, nil
}

func newHistoryTransactionControl(m types.Message) (historyTransactionControl, error) {
	removal, err := types.NewConsumerHistoryRemoval(m)
	if err != nil {
		return historyTransactionControl{}, err
	}
	return historyTransactionControl{removal, m.ProducerID, m.TransactionMarker, m.ControlBatchCoordinatorEpoch}, nil
}

// PermitsTransactionRemoval is consumed only together with Removals by
// the checked storage installer. It never grants permission for a generic key
// compactor or a new removal list.
func (p *ConsumerHistoryCompactionPlan) PermitsTransactionRemoval(m types.Message) bool {
	fence, ok := p.transactions[m.TransactionalID]
	return ok && m.Epoch < fence.epoch && m.Offset < fence.offset && (m.TransactionMarker != types.TransactionMarkerNone || m.ProducerID == fence.producer)
}

func (p *ConsumerHistoryCompactionPlan) HasTransactionRemovals() bool {
	return len(p.transactions) != 0
}

func historyTransactionOf(m types.Message) historyTransactionKey {
	return historyTransactionKey{m.TransactionalID, m.Epoch}
}

// selectRetiredTransactions adds only complete old processing epochs. Controls
// are never removed ahead of intents in other segments. Keeping an intent as a
// producer/provenance witness also keeps its marker, so every intermediate
// single-segment publication remains independently recoverable.
func (p *ConsumerHistoryCompactionPlan) selectRetiredTransactions(transactions map[historyTransactionKey]*historyTransaction, keep map[uint64]bool) {
	anchors := make(map[string]consumerHistoryTransactionFence)
	for key, tx := range transactions {
		for _, intent := range tx.intents {
			if !intent.valid {
				continue
			}
			old, exists := anchors[key.id]
			if !exists || key.epoch > old.epoch || key.epoch == old.epoch && intent.removal.Offset > old.offset {
				anchors[key.id] = consumerHistoryTransactionFence{intent.producer, key.epoch, intent.removal.Offset}
			}
		}
	}
	for _, anchor := range anchors {
		keep[anchor.offset] = true
	}
	p.transactions = make(map[string]consumerHistoryTransactionFence)
	for key, tx := range transactions {
		fence, ok := anchors[key.id]
		if !ok || fence.producer == "" || fence.epoch <= key.epoch || len(tx.markers) == 0 {
			continue
		}
		marker := tx.markers[0]
		valid := true
		seen := make(map[int64]bool)
		for _, control := range tx.markers {
			if control.removal.Offset >= fence.offset || control.coordinatorEpoch <= 0 ||
				control.producer != fmt.Sprintf("txn-history:%s:%s", key.id, control.marker) ||
				control.marker != marker.marker || seen[control.coordinatorEpoch] {
				valid = false
				break
			}
			seen[control.coordinatorEpoch] = true
		}
		for _, intent := range tx.intents {
			if !intent.valid || intent.coordinatorEpoch > marker.coordinatorEpoch || intent.producer != fence.producer ||
				intent.removal.Offset >= marker.removal.Offset {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		allRemoved := true
		used := false
		for _, intent := range tx.intents {
			if intent.removal.Offset < p.first || intent.removal.Offset >= p.end || keep[intent.removal.Offset] {
				allRemoved = false
				continue
			}
			p.removed = append(p.removed, intent.removal)
			used = true
		}
		if allRemoved {
			for _, control := range tx.markers {
				if control.removal.Offset >= p.first && control.removal.Offset < p.end && !keep[control.removal.Offset] {
					p.removed = append(p.removed, control.removal)
					used = true
				}
			}
		}
		if used {
			p.transactions[key.id] = fence
		}
	}
	sort.Slice(p.removed, func(i, j int) bool { return p.removed[i].Offset < p.removed[j].Offset })
}
