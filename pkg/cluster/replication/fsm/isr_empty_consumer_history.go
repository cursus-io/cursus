package fsm

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
)

// ConsumerEmptyISRProof is comparable independently of the retained physical
// layout. Authority binds the fixed replay vector to replicated metadata.
type ConsumerEmptyISRProof struct {
	AuthorityDigest     string `json:"authority_digest"`
	HistoryVectorDigest string `json:"history_vector_digest"`
	ReplayDigest        string `json:"replay_digest"`
	LocalWitnessID      string `json:"local_witness_id"`
	PartitionOnly       bool   `json:"partition_only,omitempty"`
}

func digestEmptyISRValue(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// Caller holds f.mu. The complete vector includes assignment, ISR revision,
// leader and lifecycle epochs, and authoritative committed ends.
func (f *BrokerFSM) consumerEmptyISRAuthorityLocked() (string, []PartitionMetadata, error) {
	def := f.topicState[config.ConsumerOffsetsTopicName]
	if !f.consumerEmptyISRActivated || def == nil || def.Partitions <= 0 || !config.HasCleanupPolicy(def.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
		return "", nil, fmt.Errorf("consumer empty ISR recovery is not activated")
	}
	metadata := make([]PartitionMetadata, def.Partitions)
	for i := range metadata {
		m := f.getPartitionMetadataLocked(fmt.Sprintf("%s-%d", def.Name, i))
		if m == nil || !m.CommittedHWMKnown || m.LocalCommit || m.LifecycleEpoch != def.LifecycleEpoch {
			return "", nil, fmt.Errorf("consumer empty ISR replay authority missing at partition %d", i)
		}
		metadata[i] = *m
	}
	if !f.consumerDistributedRecoveryLocked() {
		digest, err := digestEmptyISRValue(struct {
			Definition *topic.Definition
			Metadata   []PartitionMetadata
			Revision   uint64
			MinISR     int
		}{def, metadata, f.consumerEmptyISRRevision, f.consumerEmptyISRMinISR})
		return digest, metadata, err
	}
	type process struct {
		Status, Incarnation string
		Epoch               uint64
		Protocol            int
	}
	processes := make(map[string]process)
	for _, m := range metadata {
		for _, id := range m.Replicas {
			if b := f.brokers[id]; b != nil {
				processes[id] = process{b.Status, b.IncarnationID, b.IncarnationEpoch, b.RecoveryProtocol}
			}
		}
	}
	digest, err := digestEmptyISRValue(struct {
		Definition *topic.Definition
		Metadata   []PartitionMetadata
		Revision   uint64
		Processes  map[string]process
		MinISR     int
	}{def, metadata, f.consumerEmptyISRRevision, processes, f.consumerEmptyISRMinISR})
	return digest, metadata, err
}

type consumerEmptyISRReplayPartition struct {
	partition      *topic.Partition
	generation     disk.ContentGeneration
	visibility     topic.ConsumerHistoryVisibility
	end            uint64
	raw            []types.Message
	visible        []bool
	rawDigest      string
	remoteIdentity string
	cacheBytes     int
	cached         bool
}

// Bound decoded recovery data per broker, including a conservative allowance
// for the in-memory message, slice capacity, and visibility flag.
const consumerEmptyISRCacheLimit = 32 << 20

func (p consumerEmptyISRReplayPartition) samePrefix(old consumerEmptyISRReplayPartition) bool {
	return p.partition == old.partition && p.generation == old.generation
}

func (p consumerEmptyISRReplayPartition) sameCut(old consumerEmptyISRReplayPartition) bool {
	return p.samePrefix(old) && p.end == old.end && p.visibility == old.visibility
}

type consumerEmptyISRReplayReader struct {
	ctx            context.Context
	partitions     []consumerEmptyISRReplayPartition
	started        time.Time
	records, bytes int64
	cacheBytes     int
	reused, suffix int
	replayReused   bool
	remote         ConsumerCertifiedReplaySource
}

func (r *consumerEmptyISRReplayReader) ExistingPartitionCount(name string) (int, error) {
	if name != config.ConsumerOffsetsTopicName {
		return 0, fmt.Errorf("unexpected consumer replay topic")
	}
	return len(r.partitions), nil
}
func (r *consumerEmptyISRReplayReader) EarliestTopicOffset(_ string, _ int) (uint64, error) {
	return 0, nil
}
func (r *consumerEmptyISRReplayReader) EndTopicOffset(_ string, p int) (uint64, error) {
	return r.partitions[p].end, nil
}

func (r *consumerEmptyISRReplayReader) readPage(input consumerEmptyISRReplayPartition, start uint64, records int) (disk.RetainedPage, error) {
	page, err := input.partition.ReadReplicaRetainedPage(r.ctx, start, input.end, min(records, 256), 1<<20)
	if errors.Is(err, disk.ErrRetainedPageLimit) {
		return input.partition.ReadReplicaRetainedPage(r.ctx, start, input.end, 1, disk.MaxMessageSize)
	}
	return page, err
}

func (r *consumerEmptyISRReplayReader) ReadCommittedConsumerMetadata(_ string, p int, offset uint64, maxRecords int) ([]types.Message, error) {
	input := r.partitions[p]
	if input.partition == nil {
		if r.remote == nil {
			return nil, errConsumerEmptyISRCoverage
		}
		messages, err := r.remote.ReadCommittedConsumerMetadata(consumerOffsets, p, offset, min(maxRecords, 256))
		if err != nil {
			return nil, err
		}
		bytes := 0
		for _, m := range messages {
			bytes += len(m.Payload) + len(m.Key) + 512
		}
		if err := r.pace(len(messages), bytes); err != nil {
			return nil, err
		}
		return messages, nil
	}
	if input.cached {
		if maxRecords <= 0 {
			return nil, fmt.Errorf("consumer empty ISR replay requires a positive page limit")
		}
		first := sort.Search(len(input.raw), func(i int) bool { return input.raw[i].Offset >= offset })
		for first < len(input.raw) {
			if err := r.ctx.Err(); err != nil {
				return nil, err
			}
			last := min(first+min(maxRecords, 256), len(input.raw))
			messages := make([]types.Message, 0, last-first)
			for i := first; i < last; i++ {
				if input.visible[i] {
					messages = append(messages, input.raw[i])
				}
			}
			if len(messages) != 0 {
				return messages, nil
			}
			first = last
		}
		return nil, r.ctx.Err()
	}
	for cursor := offset; cursor < input.end; {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		page, err := r.readPage(input, cursor, maxRecords)
		if err != nil {
			return nil, err
		}
		if page.ContentGeneration != input.generation || page.EndOffset <= cursor {
			return nil, disk.ErrStaleContentGeneration
		}
		messages := make([]types.Message, 0, len(page.Messages))
		err = input.partition.WithReadViewContext(r.ctx, func(view *topic.PartitionReadView) error {
			for _, message := range page.Messages {
				visible, err := view.ConsumerReplayIndexTransactionVisible(message, input.end)
				if err != nil {
					return err
				}
				if visible {
					messages = append(messages, message)
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if err := r.pace(len(page.Messages), page.DecodedBytes); err != nil {
			return nil, err
		}
		if len(messages) != 0 {
			return messages, nil
		}
		cursor = page.EndOffset
	}
	return nil, r.ctx.Err()
}

// Split whole seconds from the remainder to avoid overflow for large scans.
func replayWorkDuration(work, perSecond int64) time.Duration {
	return time.Duration(work/perSecond)*time.Second + time.Duration(work%perSecond)*time.Second/time.Duration(perSecond)
}

// Cumulative pacing includes invisible records and never holds a read view
// while waiting. Proof work cannot compete unboundedly with Raft.
func (r *consumerEmptyISRReplayReader) pace(records, bytes int) error {
	r.records += int64(records)
	r.bytes += int64(bytes)
	delay := max(replayWorkDuration(r.records, 4000), replayWorkDuration(r.bytes, 8<<20)) - time.Since(r.started)
	if delay <= 0 {
		return r.ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-r.ctx.Done():
		return r.ctx.Err()
	case <-timer.C:
		return nil
	}
}

// validatePartition shares one physical scan between the strict replay and
// raw witness. Only an append to the same storage generation can reuse a
// prefix. A changed cut or transaction token re-evaluates visibility of all
// cached records because a later marker can change an earlier intent.
func (r *consumerEmptyISRReplayReader) validatePartition(p int, old consumerEmptyISRReplayPartition) error {
	input := &r.partitions[p]
	remaining := consumerEmptyISRCacheLimit - r.cacheBytes
	if input.sameCut(old) && old.rawDigest != "" {
		input.rawDigest = old.rawDigest
		if old.cached && old.cacheBytes <= remaining {
			input.raw, input.visible, input.cacheBytes, input.cached = old.raw, old.visible, old.cacheBytes, true
			r.cacheBytes += old.cacheBytes
		}
		r.reused++
		return nil
	}
	witness := coordinator.NewConsumerEmptyISRRawWitness()
	input.cached = true
	observe := func(messages []types.Message, cost int) error {
		if input.cached && cost > remaining-input.cacheBytes {
			input.raw, input.visible, input.cacheBytes, input.cached = nil, nil, 0, false
		}
		err := input.partition.WithReadViewContext(r.ctx, func(view *topic.PartitionReadView) error {
			for _, m := range messages {
				visible, err := view.ConsumerReplayIndexTransactionVisible(m, input.end)
				if err != nil {
					return err
				}
				if err := witness.Observe(m, m.TransactionalID != "" && visible); err != nil {
					return fmt.Errorf("consumer empty ISR raw transaction or producer witness invalid")
				}
				if input.cached {
					input.raw = append(input.raw, m)
					input.visible = append(input.visible, visible)
				}
			}
			return nil
		})
		if input.cached {
			input.cacheBytes += cost
		}
		return err
	}
	cursor := uint64(0)
	if input.samePrefix(old) && old.cached && old.end <= input.end {
		// The previous slices are immutable; build a fresh copy with visibility
		// resolved at the new cut. Charge the old cache exactly once.
		if old.cacheBytes > remaining {
			input.cached = false
		}
		for first := 0; first < len(old.raw); first += 256 {
			if err := r.ctx.Err(); err != nil {
				return err
			}
			last := min(first+256, len(old.raw))
			if err := observe(old.raw[first:last], 0); err != nil {
				return err
			}
		}
		if input.cached {
			input.cacheBytes = old.cacheBytes
		}
		cursor = old.end
		r.suffix++
	}
	for cursor < input.end {
		page, err := r.readPage(*input, cursor, 256)
		if err != nil {
			return err
		}
		if page.ContentGeneration != input.generation || page.EndOffset <= cursor {
			return disk.ErrStaleContentGeneration
		}
		if err := observe(page.Messages, page.DecodedBytes+512*len(page.Messages)); err != nil {
			return err
		}
		if err := r.pace(len(page.Messages), page.DecodedBytes); err != nil {
			return err
		}
		cursor = page.EndOffset
	}
	digest, err := witness.Digest(input.end)
	if err != nil {
		return err
	}
	input.rawDigest = digest
	r.cacheBytes += input.cacheBytes
	return nil
}

type consumerEmptyISRReplayResult struct {
	proof           ConsumerEmptyISRProof
	history         []string
	retained        map[int]disk.RetainedPrefix
	reader          *consumerEmptyISRReplayReader
	work            *coordinator.ConsumerHistoryWork
	pin             *disk.ContentGenerationPin
	distributed     bool
	evidenceInvalid bool
	txn             *transaction.Manager
	decision        uint64
}

// A published proof may have reached the Raft leader. Revalidation can renew
// its local visibility/coordinator tokens only for the identical pinned data
// and semantic identity. The old pin must survive until authority changes.
func (r *consumerEmptyISRReplayResult) renewPinnedWitness(previous *consumerEmptyISRReplayResult) bool {
	if previous.pin == nil || r.proof.AuthorityDigest != previous.proof.AuthorityDigest ||
		r.proof.HistoryVectorDigest != previous.proof.HistoryVectorDigest || r.proof.ReplayDigest != previous.proof.ReplayDigest ||
		len(r.reader.partitions) != len(previous.reader.partitions) {
		return false
	}
	for i, current := range r.reader.partitions {
		old := previous.reader.partitions[i]
		if r.distributed && previous.distributed && old.partition == nil {
			continue
		}
		if !current.samePrefix(old) || current.end != old.end {
			return false
		}
	}
	if r.distributed && previous.distributed {
		// A previously remote partition may have caught up locally without
		// changing the Raft cut. Pin the expanded local set before releasing
		// the previous proof's pins. Existing sealed data is never dropped.
		tokens := make([]disk.ContentGeneration, 0, len(r.reader.partitions))
		for _, input := range r.reader.partitions {
			if input.partition != nil {
				tokens = append(tokens, input.generation)
			}
		}
		pin, err := disk.TryPinContentGenerations(tokens)
		if err != nil {
			return false
		}
		previous.pin.Release()
		previous.pin, r.pin = nil, pin
		return true
	}
	r.pin, previous.pin = previous.pin, nil
	return true
}

// Caller holds consumerEmptyISRScanMu while reading the previous local cache.
func (f *BrokerFSM) buildConsumerEmptyISRReplay(ctx context.Context) (*consumerEmptyISRReplayResult, error) {
	unlock, err := lockSourceContext(ctx, &f.transitionMu, &f.materializationMu)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	tm, cd := f.tm, f.cd
	def := copyTopicDefinition(f.topicState[config.ConsumerOffsetsTopicName])
	f.mu.RUnlock()
	unlock()
	if err != nil {
		return nil, err
	}
	if tm == nil || cd == nil || def == nil {
		return nil, fmt.Errorf("consumer empty ISR replay dependencies unavailable")
	}
	work, err := cd.CaptureEmptyISRReplayWork()
	if err != nil {
		return nil, err
	}
	local := tm.GetTopic(def.Name)
	if local == nil || !reflect.DeepEqual(local.Definition(), *def) {
		return nil, fmt.Errorf("consumer empty ISR local definition changed")
	}
	reader := &consumerEmptyISRReplayReader{ctx: ctx, partitions: make([]consumerEmptyISRReplayPartition, len(metadata)), started: time.Now()}
	history := make([]string, len(metadata))
	previous := f.consumerEmptyISRCache
	for i, m := range metadata {
		p, err := local.GetPartition(i)
		if err != nil {
			return nil, err
		}
		if p.GetHWM() != m.CommittedHWM || p.NextOffset() < m.CommittedHWM ||
			p.BootstrapPending() || p.SnapshotRecoveryPending() || p.RecoveryError() != nil || cd.PendingConsumerLogRepair(i) != 0 {
			return nil, fmt.Errorf("%w at partition %d", errConsumerEmptyISRCoverage, i)
		}
		generation, err := p.CaptureReplicaContentGeneration(ctx)
		if err != nil {
			return nil, err
		}
		var visibility topic.ConsumerHistoryVisibility
		err = p.WithReadViewContext(ctx, func(view *topic.PartitionReadView) error {
			if view.FirstOffset() != 0 || view.CommittedEnd() != m.CommittedHWM {
				return fmt.Errorf("consumer empty ISR replay requires complete durable history")
			}
			var ok bool
			visibility, ok = view.ConsumerHistoryVisibility()
			if !ok {
				return fmt.Errorf("consumer empty ISR transaction visibility unavailable")
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		reader.partitions[i] = consumerEmptyISRReplayPartition{partition: p, generation: generation, visibility: visibility, end: m.CommittedHWM}
	}
	raw := make([]string, len(metadata))
	retained := make(map[int]disk.RetainedPrefix)
	for i, input := range reader.partitions {
		var old consumerEmptyISRReplayPartition
		if previous != nil && i < len(previous.reader.partitions) {
			old = previous.reader.partitions[i]
		}
		// The disk history chain already checkpoints append-only suffixes.
		// Recheck durability even when the complete digest is cached.
		h, observed, err := input.partition.ReplicaConsumerHistoryDigestPaced(ctx, 0, input.end, 8<<20)
		if err != nil {
			return nil, err
		}
		if observed != input.generation {
			return nil, disk.ErrStaleContentGeneration
		}
		history[i] = h
		if previous != nil && input.samePrefix(old) && input.end == old.end && h == previous.history[i] {
			if prefix, ok := previous.retained[i]; ok {
				retained[i] = prefix
			}
		} else if input.samePrefix(old) && input.end == old.end {
			// A different history digest at the same local generation is
			// inconsistent evidence. Never reuse the cached replay.
			return nil, disk.ErrConsumerHistoryProofUnavailable
		}
		if err := reader.validatePartition(i, old); err != nil {
			return nil, err
		}
		raw[i] = reader.partitions[i].rawDigest
	}
	result := &consumerEmptyISRReplayResult{history: history, retained: retained, reader: reader, work: work}
	vector, err := digestEmptyISRValue(history)
	if err != nil {
		return nil, err
	}
	var replay string
	if previous != nil && reader.reused == len(metadata) && vector == previous.proof.HistoryVectorDigest && cd.CheckEmptyISRReplayWork(previous.work) {
		replay = previous.proof.ReplayDigest
		reader.replayReused = true
	} else {
		replay, err = work.EmptyISRReplayDigest(reader)
		if err != nil {
			f.retainUnpublishedConsumerReplay(ctx, result)
			return nil, errConsumerEmptyISRStrictReplay
		}
		replay, err = digestEmptyISRValue(struct {
			ConsumerState string
			RawWitnesses  []string
		}{replay, raw})
		if err != nil {
			return nil, err
		}
	}
	var localID [sha256.Size]byte
	if _, err := rand.Read(localID[:]); err != nil {
		return nil, err
	}
	result.proof = ConsumerEmptyISRProof{AuthorityDigest: authority, HistoryVectorDigest: vector, ReplayDigest: replay, LocalWitnessID: hex.EncodeToString(localID[:])}
	if err := f.checkConsumerEmptyISRReplay(ctx, result); err != nil {
		f.retainUnpublishedConsumerReplay(ctx, result)
		return nil, err
	}
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_reused").Add(float64(reader.reused))
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_suffix").Add(float64(reader.suffix))
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_full").Add(float64(len(metadata) - reader.reused - reader.suffix))
	if reader.replayReused {
		metrics.ConsumerEmptyISRReplayCache.WithLabelValues("replay_reused").Inc()
	}
	return result, nil
}

// Retain completed raw scans across a moving authority without retaining a
// publishable proof or visibility-dependent digests. Each next cut rechecks
// durable history and generations and reevaluates transaction visibility.
func (f *BrokerFSM) retainUnpublishedConsumerReplay(ctx context.Context, result *consumerEmptyISRReplayResult) {
	for _, input := range result.reader.partitions {
		if err := input.partition.CheckReplicaContentGeneration(ctx, input.generation); err != nil {
			return
		}
	}
	result.proof = ConsumerEmptyISRProof{}
	result.work = nil
	for i := range result.reader.partitions {
		result.reader.partitions[i].rawDigest = ""
	}
	f.consumerEmptyISRCache = result
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("unpublished_inputs").Inc()
}

func (f *BrokerFSM) checkConsumerEmptyISRReplay(ctx context.Context, result *consumerEmptyISRReplayResult) error {
	f.mu.RLock()
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	tm, cd := f.tm, f.cd
	decisionCurrent := f.checkDistributedReplayDecisionLocked(result)
	f.mu.RUnlock()
	if err != nil || !decisionCurrent || tm == nil || cd == nil || authority != result.proof.AuthorityDigest || !cd.CheckEmptyISRReplayWork(result.work) {
		return fmt.Errorf("consumer empty ISR replay authority changed")
	}
	local := tm.GetTopic(config.ConsumerOffsetsTopicName)
	if local == nil {
		return fmt.Errorf("consumer empty ISR replay topic changed")
	}
	for i, captured := range result.reader.partitions {
		if result.distributed && captured.partition == nil {
			continue
		}
		p, err := local.GetPartition(i)
		if err != nil || p != captured.partition || p.GetHWM() != captured.end || p.NextOffset() < captured.end ||
			p.BootstrapPending() || p.SnapshotRecoveryPending() || p.RecoveryError() != nil || cd.PendingConsumerLogRepair(i) != 0 {
			return fmt.Errorf("consumer empty ISR replay partition changed")
		}
		if err := p.CheckReplicaContentGeneration(ctx, captured.generation); err != nil {
			return err
		}
		err = p.WithReadViewContext(ctx, func(view *topic.PartitionReadView) error {
			visibility, ok := view.ConsumerHistoryVisibility()
			if !ok || visibility != captured.visibility {
				return fmt.Errorf("consumer empty ISR transaction visibility changed")
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

// validateConsumerReplayEvidence runs outside the FSM transition and heartbeat
// gates. The proof scan lock protects the immutable replay inputs and any
// failed evidence check remains visible to the publication fence.
func (f *BrokerFSM) validateConsumerReplayEvidence(ctx context.Context, result *consumerEmptyISRReplayResult) error {
	for _, input := range result.reader.partitions {
		if input.partition == nil {
			continue
		}
		if err := disk.ValidateConsumerHistoryEvidence(ctx, input.generation); err != nil {
			result.evidenceInvalid = true
			return err
		}
	}
	result.evidenceInvalid = false
	return nil
}

// revalidateCachedConsumerReplay refreshes the complete evidence vector once
// per proof-building turn, even when the strict replay itself is reusable.
func (f *BrokerFSM) revalidateCachedConsumerReplay(ctx context.Context) error {
	if !f.consumerEmptyISRScanMu.TryLock() {
		return disk.ErrContentPublicationBusy
	}
	defer f.consumerEmptyISRScanMu.Unlock()
	if result := f.consumerEmptyISRReplay; result != nil {
		err := f.validateConsumerReplayEvidence(ctx, result)
		if errors.Is(err, disk.ErrStaleContentGeneration) && result.pin == nil {
			// A managed mutation before publication may legitimately replace
			// the local prefix. Its old witness may no longer be reused.
			f.consumerEmptyISRReplay = nil
			f.consumerEmptyISRCache = nil
			return nil
		}
		return err
	}
	return nil
}

// ConsumerEmptyISRProofStillLocal is the synchronous checked publication
// entry point for callers outside the heartbeat. The heartbeat uses the
// fast fence on a proof freshly checked by its dedicated worker.
func (f *BrokerFSM) ConsumerEmptyISRProofStillLocal(proof ISRCatchupProof) bool {
	if proof.ConsumerHistory == nil {
		return true
	}
	if proof.ConsumerHistory.PartitionOnly {
		if !f.consumerPartitionWitnessMu.TryLock() {
			return false
		}
		local := f.consumerPartitionWitnesses[proof.Partition]
		if local == nil || disk.ValidateConsumerHistoryEvidence(context.Background(), local.input.generation) != nil {
			if local != nil {
				local.revoked = true
			}
			f.consumerPartitionWitnessMu.Unlock()
			return false
		}
		f.consumerPartitionWitnessMu.Unlock()
	} else if err := f.revalidateCachedConsumerReplay(context.Background()); err != nil {
		return false
	}
	return f.ConsumerEmptyISRProofStillLocalFast(proof)
}

// ConsumerEmptyISRProofStillLocalFast checks the cached prefix generation again
// immediately before queuing the heartbeat. Lock contention drops the proof;
// the heartbeat must never wait for recovery I/O.
func (f *BrokerFSM) ConsumerEmptyISRProofStillLocalFast(proof ISRCatchupProof) bool {
	if proof.ConsumerHistory == nil {
		return true
	}
	if proof.ConsumerHistory.PartitionOnly {
		return f.consumerPartitionWitnessStillLocal(proof)
	}
	outcome := "publication_local_busy"
	defer func() { metrics.EmptyISRProofAttempts.WithLabelValues(outcome).Inc() }()
	if (f.consumerEmptyISRProofDisabled.Load() && !proof.ConsumerReadmission) || !f.consumerEmptyISRScanMu.TryLock() {
		return false
	}
	defer f.consumerEmptyISRScanMu.Unlock()
	result := f.consumerEmptyISRReplay
	if result == nil || result.evidenceInvalid || result.proof != *proof.ConsumerHistory || !f.mu.TryRLock() {
		return false
	}
	defer f.mu.RUnlock()
	outcome = "publication_authority"
	if f.cd == nil || f.validateCertifiedISRRecoveryWitnessLocked(proof, proof.ConsumerReadmission) != nil || !f.cd.CheckEmptyISRReplayWork(result.work) || !f.checkDistributedReplayDecisionLocked(result) {
		return false
	}
	tokens := make([]disk.ContentGeneration, 0, len(result.reader.partitions))
	for i, partition := range result.reader.partitions {
		if result.distributed && partition.partition == nil {
			if i == proof.Partition {
				return false
			}
			continue
		}
		outcome = "publication_visibility"
		metadata := f.partitionMetadata[proof.Topic+"-"+strconv.Itoa(i)]
		// A non-ISR replica of another partition may still need destructive
		// tail repair. Do not pin it while its speculative suffix remains.
		if metadata == nil || !partition.partition.TryCheckConsumerHistoryVisibility(partition.visibility, partition.end,
			i == proof.Partition || !containsString(metadata.ISR, proof.BrokerID)) {
			return false
		}
		outcome = "publication_catchup"
		if i == proof.Partition && proof.ConsumerReadmission && f.partitionMetadata[proof.Topic+"-"+strconv.Itoa(proof.Partition)].Leader != proof.BrokerID &&
			!partition.partition.TryCheckReplicaCatchupWitness(proof.LeaderEpoch, proof.LifecycleEpoch, proof.CommittedHWM, partition.generation) {
			return false
		}
		tokens = append(tokens, partition.generation)
	}
	outcome = "publication_generation"
	if result.pin == nil {
		pin, err := disk.TryPinContentGenerations(tokens)
		if err != nil {
			if errors.Is(err, disk.ErrContentPublicationBusy) {
				outcome = "publication_generation_busy"
			}
			return false
		}
		result.pin = pin
	} else if err := disk.TryPublishIfContentGenerations(tokens, func() {}); err != nil {
		if errors.Is(err, disk.ErrContentPublicationBusy) {
			outcome = "publication_generation_busy"
		}
		return false
	}
	outcome = "published"
	return true
}

// Release a published proof's storage pin only when replicated authority has
// changed, so an in-flight proof cannot race a managed prefix rewrite. This
// also runs on partitions that no longer need any proof.
func (f *BrokerFSM) releaseStaleConsumerEmptyISRReplay() {
	if !f.consumerEmptyISRScanMu.TryLock() {
		return
	}
	defer f.consumerEmptyISRScanMu.Unlock()
	result := f.consumerEmptyISRReplay
	if result == nil && f.consumerEmptyISRCache == nil {
		return
	}
	f.mu.RLock()
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	blocked := authority == f.consumerEmptyISRConflictAuthority
	f.mu.RUnlock()
	if result != nil && (err != nil || blocked || authority != result.proof.AuthorityDigest) {
		result.pin.Release()
		result.pin = nil
		f.consumerEmptyISRReplay = nil
	}
	// A cache holds only local scan inputs, never a published witness. Release
	// the decoded records once all consumer replicas are healthy again.
	needsRecovery := false
	for _, m := range metadata {
		if len(m.ISR) < len(m.Replicas) || len(m.RecoveryReplicas) != 0 {
			needsRecovery = true
			break
		}
	}
	if err != nil || blocked || !needsRecovery {
		f.consumerEmptyISRCache = nil
	}
}
