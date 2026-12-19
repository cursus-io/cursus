package coordinator

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"reflect"

	"github.com/cursus-io/cursus/pkg/types"
)

// ConsumerHistoryCompactionPlan is a non-serializable certificate for replacing
// ONE atomic range (normally one closed segment). It is not a replay cache or a
// cluster activation gate. Only the owning coordinator and recovery lease may
// validate it. Cluster activation and storage installation are separate gates.
type ConsumerHistoryCompactionPlan struct {
	owner                         *Coordinator
	stamp                         consumerMetadataReplayStamp
	partition                     int
	first                         uint64
	end                           uint64
	bounds                        []consumerReplayIndexPartition
	removed                       []types.ConsumerHistoryRemoval
	transactions                  map[string]consumerHistoryTransactionFence
	subsequenceSafe               bool
	detached                      bool
	readRecords, readPayloadBytes int64
}

type consumerHistoryRemovalCandidate struct {
	removal        types.ConsumerHistoryRemoval
	group          string
	offsetSnapshot bool
}

type historyProducerWitness struct {
	epoch    int64
	sequence uint64
	offset   uint64
}

// ReadWork counts decoded source records and key/payload bytes, including
// repeated full/raw/filtered reads. These are not physical device I/O bytes.
func (p *ConsumerHistoryCompactionPlan) ReadWork() (int64, int64) {
	return p.readRecords, p.readPayloadBytes
}

func (p *ConsumerHistoryCompactionPlan) observeRead(messages []types.Message) {
	p.readRecords += int64(len(messages))
	for _, m := range messages {
		p.readPayloadBytes += int64(len(m.Key) + len(m.Payload))
	}
}

// Removals returns detached fingerprints in physical offset order. The checked
// installer must match each fingerprint against the original frame before it
// atomically replaces a closed segment. This is not a key-compaction permit.
func (p *ConsumerHistoryCompactionPlan) Removals() []types.ConsumerHistoryRemoval {
	return append([]types.ConsumerHistoryRemoval(nil), p.removed...)
}

func (p *ConsumerHistoryCompactionPlan) RemovalCount() int {
	return len(p.removed)
}

// historyPlanReader deliberately does not expose the index interface. Both
// validation replays must read authoritative logs, even if a valid cache exists.
type historyPlanReader struct {
	ConsumerMetadataCommittedReader
	read func(string, int, uint64, int) ([]types.Message, error)
}

func (r *historyPlanReader) ReadCommittedConsumerMetadata(topic string, p int, next uint64, max int) ([]types.Message, error) {
	return r.read(topic, p, next, max)
}

// PrepareConsumerHistoryCompaction requires a fixed committed cut and durable
// source generation for ALL metadata partitions, FSM transition exclusion and
// an exclusive recovery lease. Production reads can use page-scoped ordinary
// views; changed source identities invalidate the final certificate.
// It certifies a single half-open range. It never applies recovered state or
// writes a cache. The caller must separately prove a durable cluster activation
// and that this range is one atomically replaceable closed storage segment.
func (c *Coordinator) PrepareConsumerHistoryCompaction(source ConsumerMetadataIndexReader, partition int, first, end uint64) (*ConsumerHistoryCompactionPlan, error) {
	return c.prepareConsumerHistoryCompaction(source, partition, first, end, false)
}

func (c *Coordinator) prepareConsumerHistoryCompaction(source ConsumerMetadataIndexReader, partition int, first, end uint64, orderedSweep bool) (*ConsumerHistoryCompactionPlan, error) {
	stamp, err := c.captureConsumerMetadataReplayStamp()
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, fmt.Errorf("consumer history certification requires a durable source")
	}
	count, err := source.ExistingPartitionCount(c.offsetTopic)
	if err != nil {
		return nil, err
	}
	if partition < 0 || partition >= count || first >= end {
		return nil, fmt.Errorf("invalid consumer history candidate range")
	}
	plan := &ConsumerHistoryCompactionPlan{owner: c, stamp: stamp, partition: partition, first: first, end: end}
	bounded := &boundedMetadataReader{bounds: make(map[int]metadataReadRange), read: source.ReadCommittedConsumerMetadata}
	selectors := make([]*indexedMetadataReader, count)
	digests := make([]hash.Hash, count)
	for p := 0; p < count; p++ {
		b, err := metadataBounds(source, c.offsetTopic, p)
		if err != nil {
			return nil, err
		}
		identity, err := source.ConsumerMetadataIndexIdentity(p)
		if err != nil {
			return nil, fmt.Errorf("consumer history source identity unavailable: %w", err)
		}
		if identity == "" {
			return nil, fmt.Errorf("consumer history source identity is empty")
		}
		bounded.bounds[p] = b
		plan.bounds = append(plan.bounds, consumerReplayIndexPartition{identity, b.first, b.end})
		selectors[p] = &indexedMetadataReader{eligible: true, discardTransactionHistory: true, selected: make(map[replayIndexKey]consumerReplayIndexRecord), epochs: make(map[string]uint64)}
		digests[p] = sha256.New()
	}
	b := bounded.bounds[partition]
	if first < b.first || end > b.end {
		return nil, fmt.Errorf("consumer history candidate exceeds committed range")
	}
	var candidates []consumerHistoryRemovalCandidate
	// Match partition recovery's producer ordering, which is epoch/sequence/
	// offset, not simply physical arrival order. Also keep the last physical
	// producer record for legacy sequence-zero writers.
	producerHigh := make(map[string]historyProducerWitness)
	producerLast := make(map[string]uint64)
	transactions := make(map[historyTransactionKey]*historyTransaction)
	intentSources := make(map[string]uint64)
	subsequence := historySubsequenceProof{
		valid:     true,
		last:      make(map[replayIndexKey]historyRecordOrder),
		sources:   make(map[string]map[int]bool),
		unordered: make(map[string]bool),
	}
	fullReader := &historyPlanReader{ConsumerMetadataCommittedReader: source}
	prefixScan := false
	fullReader.read = func(topic string, p int, next uint64, max int) ([]types.Message, error) {
		messages, err := bounded.ReadTopicPartition(topic, p, next, max)
		if prefixScan && p < len(c.checkpointStartOffsets) {
			cut := c.checkpointStartOffsets[p]
			for i, message := range messages {
				if message.Offset >= cut {
					messages = messages[:i]
					break
				}
			}
		}
		plan.observeRead(messages)
		if err != nil {
			return nil, err
		}
		for _, m := range messages {
			protected, err := protectedConsumerHistoryTransaction(m)
			if err != nil {
				return nil, err
			}
			if protected {
				if p == partition && m.TransactionMarker == types.TransactionMarkerNone {
					r, _, _ := decodeConsumerMetadataRecord(m.Payload)
					intentSources[r.Group] = m.Offset
				}
				continue
			}
			record, versioned, err := decodeConsumerMetadataRecord(m.Payload)
			legacyPrefix := !versioned && prefixScan && p < len(c.checkpointStartOffsets) && m.Offset < c.checkpointStartOffsets[p]
			if legacyPrefix && err == nil {
				_, _, _, err = parseOffsetLogPayload(m.Payload)
			}
			if err != nil || !versioned && !legacyPrefix || indexTransaction(m) || versioned && (record.Type == ConsumerMetadataRecordTransactionalOffsetSnapshot || m.Key != consumerMetadataRecordKey(record)) {
				return nil, fmt.Errorf("consumer history requires nontransactional versioned metadata at %d:%d", p, m.Offset)
			}
			if err := json.NewEncoder(digests[p]).Encode(m); err != nil {
				return nil, err
			}
			if p == partition && m.Offset >= first && m.Offset < end {
				candidate, err := types.NewConsumerHistoryRemoval(m)
				if err != nil {
					return nil, err
				}
				candidates = append(candidates, consumerHistoryRemovalCandidate{
					removal: candidate, group: record.Group, offsetSnapshot: record.Type == ConsumerMetadataRecordOffsetSnapshot,
				})
			}
		}
		return messages, selectors[p].observe(p, messages, false)
	}
	// Replay starts at the checkpoint cut, but the compaction certificate must
	// still inspect and account for every retained physical record before it.
	// This keeps raw/committed parity and permits safe removal of old records.
	if c.checkpointStartOffsets != nil {
		prefixScan = true
		for p, cut := range c.checkpointStartOffsets {
			if p >= count || cut > bounded.bounds[p].end || cut < bounded.bounds[p].first {
				return nil, fmt.Errorf("consumer history checkpoint cut is outside committed bounds")
			}
			for next := bounded.bounds[p].first; next < cut; {
				messages, err := fullReader.read(c.offsetTopic, p, next, 1024)
				if err != nil {
					return nil, err
				}
				if len(messages) == 0 {
					break
				}
				next = messages[len(messages)-1].Offset + 1
			}
		}
		prefixScan = false
	}
	full, err := c.PrepareFullConsumerMetadataReplay(fullReader)
	if err != nil {
		return nil, err
	}
	for _, group := range full.scratch.groups {
		if group.RegistrationInferred || group.RegistrationEpoch == 0 {
			return nil, fmt.Errorf("consumer history contains inferred registration")
		}
	}
	for _, selector := range selectors {
		for group, epoch := range selector.epochs {
			if epoch > full.scratch.groupEpochs[group] {
				return nil, fmt.Errorf("consumer history contains an orphan future epoch")
			}
		}
	}
	// A committed reader can hide open/aborted transactions. Certify the raw
	// range independently, including all message metadata, before any deletion.
	raw := &boundedMetadataReader{bounds: bounded.bounds, read: func(_ string, p int, next uint64, max int) ([]types.Message, error) {
		return source.ReadRawConsumerMetadataIndex(p, next, max)
	}}
	for p, b := range plan.bounds {
		digest := sha256.New()
		for next := b.First; next < b.End; {
			messages, err := raw.ReadTopicPartition(c.offsetTopic, p, next, 1024)
			plan.observeRead(messages)
			if err != nil {
				return nil, err
			}
			if len(messages) == 0 {
				break
			}
			for _, m := range messages {
				next = m.Offset + 1
				if m.TransactionMarker == types.TransactionMarkerNone {
					r, versioned, decodeErr := decodeConsumerMetadataRecord(m.Payload)
					legacyPrefix := orderedSweep && p < len(c.checkpointStartOffsets) && m.Offset < c.checkpointStartOffsets[p]
					if decodeErr != nil || !versioned && !legacyPrefix {
						subsequence.valid = false
					} else if versioned {
						subsequence.observe(p, partition, r)
					}
				}
				if p == partition && m.ProducerID != "" {
					producerLast[m.ProducerID] = m.Offset
					previous, exists := producerHigh[m.ProducerID]
					if m.SeqNum > 0 && (!exists || m.Epoch > previous.epoch || m.Epoch == previous.epoch && (m.SeqNum > previous.sequence || m.SeqNum == previous.sequence && m.Offset > previous.offset)) {
						producerHigh[m.ProducerID] = historyProducerWitness{m.Epoch, m.SeqNum, m.Offset}
					}
				}
				protected, err := protectedConsumerHistoryTransaction(m)
				if err != nil {
					return nil, err
				}
				if protected {
					if p == partition && indexTransaction(m) {
						key := historyTransactionOf(m)
						tx := transactions[key]
						if tx == nil {
							tx = &historyTransaction{}
							transactions[key] = tx
						}
						if m.TransactionMarker != types.TransactionMarkerNone {
							control, err := newHistoryTransactionControl(m)
							if err != nil {
								return nil, err
							}
							tx.markers = append(tx.markers, control)
						} else {
							intent, err := newHistoryTransactionIntent(m)
							if err != nil {
								return nil, err
							}
							tx.intents = append(tx.intents, intent)
						}
					}
					continue
				}
				if err := json.NewEncoder(digest).Encode(m); err != nil {
					return nil, err
				}
				next = m.Offset + 1
			}
		}
		if !reflect.DeepEqual(digest.Sum(nil), digests[p].Sum(nil)) {
			return nil, fmt.Errorf("consumer history raw and committed records differ")
		}
	}
	keep := make(map[uint64]bool)
	for _, entry := range selectors[partition].selected {
		keep[entry.Message.Offset] = true
		r, _, _ := decodeConsumerMetadataRecord(entry.Message.Payload)
		delete(intentSources, r.Group)
	}
	for _, offset := range intentSources {
		keep[offset] = true
	}
	for _, offset := range producerLast {
		keep[offset] = true
	}
	for _, witness := range producerHigh {
		keep[witness.offset] = true
	}
	preservedForSweep := false
	for _, candidate := range candidates {
		if keep[candidate.removal.Offset] {
			continue
		}
		// Keep legacy checkpoint coverage and the ordering-sensitive metadata
		// of mixed or unordered groups. Replay sorts offset snapshots by
		// epoch/revision and checks monotonically complete offsets. With those
		// groups' other records fixed, retaining their newest offset witnesses
		// makes every intermediate subset a valid replay of the same state.
		if orderedSweep && subsequence.valid && (candidate.group == "" || !candidate.offsetSnapshot && !subsequence.orderedGroup(candidate.group, partition)) {
			preservedForSweep = true
			continue
		}
		plan.removed = append(plan.removed, candidate.removal)
	}
	plan.selectRetiredTransactions(transactions, keep)
	plan.subsequenceSafe = subsequence.safe(partition)
	if orderedSweep && subsequence.valid {
		plan.subsequenceSafe = len(plan.removed) != 0 || plan.subsequenceSafe && !preservedForSweep
	}
	// Filtering an empty removal set is the identity operation. The full and
	// raw replays above already established the unmodified state and visibility.
	// Still sync and validate the certificate, including for empty segments.
	if len(plan.removed) != 0 {
		remove := make(map[uint64]bool, len(plan.removed))
		for _, m := range plan.removed {
			remove[m.Offset] = true
		}
		filtered := &historyPlanReader{ConsumerMetadataCommittedReader: source}
		// Strict replay resumes after the last RETURNED record, which can precede
		// the consumed page's end after filtering. Keep a separate scan cursor so
		// removed trailing records are decoded only once in this pass. This reader
		// belongs to this one sequential replay, never another preparation/retry.
		scanned := make(map[int]uint64, count)
		filtered.read = func(topic string, p int, next uint64, max int) ([]types.Message, error) {
			if next < scanned[p] {
				next = scanned[p]
			}
			// Empty filtered pages must not prematurely end replay.
			for next < bounded.bounds[p].end {
				messages, err := bounded.ReadTopicPartition(topic, p, next, max)
				plan.observeRead(messages)
				if err != nil || len(messages) == 0 {
					return messages, err
				}
				next = messages[len(messages)-1].Offset + 1
				scanned[p] = next
				out := make([]types.Message, 0, len(messages))
				for _, m := range messages {
					if p != partition || !remove[m.Offset] {
						out = append(out, m)
					}
				}
				if len(out) != 0 {
					return out, nil
				}
			}
			return nil, nil
		}
		candidate, err := c.PrepareFullConsumerMetadataReplay(filtered)
		if err != nil {
			return nil, fmt.Errorf("consumer history candidate replay: %w", err)
		}
		if !reflect.DeepEqual(full.scratch.ExportState(), candidate.scratch.ExportState()) || !reflect.DeepEqual(full.scratch.metadataSources, candidate.scratch.metadataSources) {
			return nil, fmt.Errorf("consumer history candidate changes state or physical provenance")
		}
	}
	if err := source.SyncConsumerMetadataIndex(); err != nil {
		return nil, err
	}
	if err := c.ValidateConsumerHistoryCompaction(source, plan); err != nil {
		return nil, err
	}
	return plan, nil
}

// Transactional offset intents do not supply ordinary snapshot authority:
// committed decisions materialize separate ordinary snapshots. Preserve every
// intent and control frame, including invisible open/aborted transactions. An
// ordinary lifecycle/offset record carrying physical transaction fields is an
// incompatible format and must not authorize deletion.
func protectedConsumerHistoryTransaction(m types.Message) (bool, error) {
	if m.TransactionMarker != types.TransactionMarkerNone {
		return true, validateCleanupTransactionControl(m)
	}
	r, versioned, err := decodeConsumerMetadataRecord(m.Payload)
	if err != nil {
		return false, err
	}
	if versioned && r.Type == ConsumerMetadataRecordTransactionalOffsetSnapshot {
		if indexTransaction(m) && (m.TransactionalID != r.TransactionalID || m.ProducerID != r.ProducerID || m.Epoch != r.ProducerEpoch) {
			return false, fmt.Errorf("consumer history transaction identity mismatch")
		}
		return true, nil
	}
	if indexTransaction(m) {
		return false, fmt.Errorf("consumer history requires versioned transaction intent")
	}
	return false, nil
}

// ValidateConsumerHistoryCompaction must run under the original FSM fence and
// lease, immediately before storage installation. It is necessary but not
// sufficient: storage must recheck the generation under its replacement lock.
func (c *Coordinator) ValidateConsumerHistoryCompaction(source ConsumerMetadataIndexReader, plan *ConsumerHistoryCompactionPlan) error {
	if source == nil || plan == nil || plan.owner != c {
		return fmt.Errorf("invalid consumer history certificate")
	}
	current, err := c.captureConsumerMetadataReplayStamp()
	if err != nil {
		return err
	}
	expected := plan.stamp
	if plan.detached {
		// The scanning lease belonged to the detached proof. Publication owns
		// a new live lease, but restore/compatibility generations must match.
		expected.lease = current.lease
	}
	if current != expected {
		return fmt.Errorf("consumer history authority changed")
	}
	count, err := source.ExistingPartitionCount(c.offsetTopic)
	if err != nil || count != len(plan.bounds) {
		return fmt.Errorf("consumer history partition count changed")
	}
	for p, old := range plan.bounds {
		b, err := metadataBounds(source, c.offsetTopic, p)
		if err != nil {
			return err
		}
		identity, err := source.ConsumerMetadataIndexIdentity(p)
		if err != nil || identity != old.Identity || b.first != old.First || b.end < old.End || !plan.detached && b.end != old.End {
			return fmt.Errorf("consumer history source changed")
		}
	}
	return nil
}
