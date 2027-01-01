package coordinator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
)

// CaptureEmptyISRReplayWork snapshots only the immutable compatibility
// baseline, including when consumer startup/recovery is pending. It does not
// acquire or complete live admission and cannot publish recovered state.
func (c *Coordinator) CaptureEmptyISRReplayWork() (*ConsumerHistoryWork, error) {
	if c == nil || c.standalone {
		return nil, ErrConsumerMetadataRecoveryStandalone
	}
	if !c.authorityMu.TryLock() {
		return nil, ErrConsumerSnapshotBusy
	}
	defer c.authorityMu.Unlock()
	if !c.mu.TryRLock() {
		return nil, ErrConsumerSnapshotBusy
	}
	defer c.mu.RUnlock()
	if !c.provenanceMu.TryLock() {
		return nil, ErrConsumerSnapshotBusy
	}
	defer c.provenanceMu.Unlock()
	g := &c.consumerAdmission
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.restoreInstalling || g.restoreError != nil {
		return nil, ErrConsumerMetadataRecovering
	}
	stamp := consumerMetadataReplayStamp{generation: c.stateImportGeneration, revision: c.authorityRevision, required: g.requiredGeneration}
	return c.copyConsumerHistoryWorkLocked(stamp, c.offsetTopicPartitionCount, c.offsetTopic)
}

// EmptyISRReplayDigest uses strict full replay with no derived replay index.
// ExportState includes deleted groups and their registration epochs, offset
// revisions, reservations and materialized transactional outcomes.
func (w *ConsumerHistoryWork) EmptyISRReplayDigest(reader ConsumerMetadataCommittedReader) (string, error) {
	if w == nil || w.proof == nil {
		return "", fmt.Errorf("missing detached consumer recovery baseline")
	}
	prepared, err := w.proof.PrepareFullConsumerMetadataReplay(reader)
	if err != nil {
		return "", err
	}
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	if err := encoder.Encode("cursus-consumer-empty-isr-replay-v1"); err != nil {
		return "", err
	}
	// Independently captured legacy checkpoints can include heartbeats
	// received at different times. For a group supplied entirely by that
	// checkpoint, LastActivity is an observation, not a log transition.
	// Normalize only the detached proof. Keep the validated checkpoint,
	// live clocks, rebalance time and all post-cut evidence intact.
	state := prepared.scratch.ExportState()
	if len(w.proof.checkpointStartOffsets) != 0 {
		for name, group := range state {
			if !group.Deleted && len(prepared.scratch.metadataSources[name]) == 0 {
				group.LastActivity = time.Time{}
			}
		}
	}
	if err := encoder.Encode(state); err != nil {
		return "", err
	}
	if err := encoder.Encode(prepared.scratch.metadataSources); err != nil {
		return "", err
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// CheckEmptyISRReplayWork compares immutable-baseline generation, restore and
// historical authority. These local tokens never cross the network.
func (c *Coordinator) CheckEmptyISRReplayWork(w *ConsumerHistoryWork) bool {
	if w == nil || w.owner != c || c == nil || !c.authorityMu.TryLock() {
		return false
	}
	defer c.authorityMu.Unlock()
	g := &c.consumerAdmission
	if !g.mu.TryLock() {
		return false
	}
	defer g.mu.Unlock()
	return !g.restoreInstalling && g.restoreError == nil &&
		w.stamp.generation == c.stateImportGeneration && w.stamp.revision == c.authorityRevision &&
		w.stamp.required == g.requiredGeneration
}

// ConsumerEmptyISRRawWitness records the producer fences and retained
// transaction evidence that must survive a certified history compaction. It
// applies the same retirement rules as the cleaner to normalize old completed
// processing epochs while preserving current intents, markers and visibility.
type ConsumerEmptyISRRawWitness struct {
	transactions map[historyTransactionKey]*historyTransaction
	producers    map[string]historyProducerWitness
	producerLast map[string]uint64
	records      map[uint64]consumerEmptyISRTransactionRecord
}

type consumerEmptyISRTransactionRecord struct {
	Offset  uint64
	Digest  [32]byte
	Visible bool
}

func NewConsumerEmptyISRRawWitness() *ConsumerEmptyISRRawWitness {
	return &ConsumerEmptyISRRawWitness{
		transactions: make(map[historyTransactionKey]*historyTransaction),
		producers:    make(map[string]historyProducerWitness),
		producerLast: make(map[string]uint64),
		records:      make(map[uint64]consumerEmptyISRTransactionRecord),
	}
}

func (w *ConsumerEmptyISRRawWitness) Observe(m types.Message, visible bool) error {
	// A malfunctioning or extraordinarily large producer/transaction inventory
	// must not exhaust broker memory while it is trying to recover.
	const maxWitnessEntries = 1 << 18
	if m.ProducerID != "" {
		if _, exists := w.producerLast[m.ProducerID]; !exists && len(w.producerLast) >= maxWitnessEntries {
			return fmt.Errorf("consumer empty ISR raw witness exceeds bounded inventory")
		}
		w.producerLast[m.ProducerID] = m.Offset
		previous, exists := w.producers[m.ProducerID]
		if m.SeqNum > 0 && (!exists || m.Epoch > previous.epoch || m.Epoch == previous.epoch &&
			(m.SeqNum > previous.sequence || m.SeqNum == previous.sequence && m.Offset > previous.offset)) {
			w.producers[m.ProducerID] = historyProducerWitness{m.Epoch, m.SeqNum, m.Offset}
		}
	}
	protected, err := protectedConsumerHistoryTransaction(m)
	if err != nil {
		return err
	}
	if !protected || !indexTransaction(m) {
		return nil
	}
	if _, exists := w.records[m.Offset]; !exists && len(w.records) >= maxWitnessEntries {
		return fmt.Errorf("consumer empty ISR raw witness exceeds bounded inventory")
	}
	removal, err := types.NewConsumerHistoryRemoval(m)
	if err != nil {
		return err
	}
	w.records[m.Offset] = consumerEmptyISRTransactionRecord{m.Offset, removal.Digest, visible}
	key := historyTransactionOf(m)
	tx := w.transactions[key]
	if tx == nil {
		tx = &historyTransaction{}
		w.transactions[key] = tx
	}
	if m.TransactionMarker != types.TransactionMarkerNone {
		control, err := newHistoryTransactionControl(m)
		if err != nil {
			return err
		}
		tx.markers = append(tx.markers, control)
	} else {
		intent, err := newHistoryTransactionIntent(m)
		if err != nil {
			return err
		}
		tx.intents = append(tx.intents, intent)
	}
	return nil
}

func (w *ConsumerEmptyISRRawWitness) Digest(end uint64) (string, error) {
	keep := make(map[uint64]bool, len(w.producers)+len(w.producerLast))
	type producer struct {
		Epoch                  int64
		Sequence, Offset, Last uint64
	}
	producerFences := make(map[string]producer, len(w.producerLast))
	for id, last := range w.producerLast {
		fence := w.producers[id]
		keep[last] = true
		if fence.sequence > 0 {
			keep[fence.offset] = true
		}
		producerFences[id] = producer{fence.epoch, fence.sequence, fence.offset, last}
	}
	plan := &ConsumerHistoryCompactionPlan{end: end}
	plan.selectRetiredTransactions(w.transactions, keep)
	for _, remove := range plan.removed {
		delete(w.records, remove.Offset)
	}
	records := make([]consumerEmptyISRTransactionRecord, 0, len(w.records))
	for _, record := range w.records {
		records = append(records, record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Offset < records[j].Offset })
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	if err := encoder.Encode(producerFences); err != nil {
		return "", err
	}
	if err := encoder.Encode(records); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
