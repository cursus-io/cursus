package fsm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
)

// Build the same strict whole-topic replay as the shared-assignment path.
// Local copies participate only for their assigned partitions and only if they
// match that partition's certificate. All other inputs are immutable detached
// certified source leases; they never count as the requester's replica vote.
func (f *BrokerFSM) buildDistributedConsumerReplay(ctx context.Context, brokerID string) (result *consumerEmptyISRReplayResult, resultErr error) {
	f.mu.RLock()
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	certificate := f.consumerPartitionCertificateLocked(authority)
	tm, cd, txn, provider := f.tm, f.cd, f.txn, f.consumerCertifiedReplayProvider
	def := copyTopicDefinition(f.topicState[consumerOffsets])
	f.mu.RUnlock()
	if err != nil || certificate == nil || tm == nil || cd == nil || def == nil {
		return nil, fmt.Errorf("%w: consumer partition certificate pending", errConsumerEmptyISRCoverage)
	}
	work, err := cd.CaptureEmptyISRReplayWork()
	if err != nil {
		return nil, err
	}
	var decision uint64
	if txn != nil {
		var ok bool
		decision, ok = txn.CaptureTransactionDecisionGeneration()
		if !ok {
			return nil, errConsumerEmptyISRStrictReplay
		}
	}
	local := tm.GetTopic(consumerOffsets)
	if local == nil || !reflect.DeepEqual(local.Definition(), *def) {
		return nil, errConsumerEmptyISRCoverage
	}
	reader := &consumerEmptyISRReplayReader{ctx: ctx, partitions: make([]consumerEmptyISRReplayPartition, len(metadata)), started: time.Now()}
	result = &consumerEmptyISRReplayResult{reader: reader, work: work, history: make([]string, len(metadata)), retained: make(map[int]disk.RetainedPrefix), distributed: true, txn: txn, decision: decision}
	var remote []int
	previous := f.consumerEmptyISRCache
	for p, m := range metadata {
		expected := certificate.Partitions[p][0]
		result.history[p] = expected.RetainedPrefix.HistoryDigest
		reader.partitions[p].end = m.CommittedHWM
		if !containsString(m.Replicas, brokerID) || cd.PendingConsumerLogRepair(p) != 0 {
			remote = append(remote, p)
			continue
		}
		input, err := captureConsumerReplayPartition(ctx, local, p, m)
		if err != nil || !containsString(m.ISR, brokerID) && input.partition.NextOffset() != input.end {
			remote = append(remote, p)
			continue
		}
		history, observed, err := input.partition.ReplicaConsumerHistoryDigestPaced(ctx, 0, input.end, 8<<20)
		if err != nil || observed != input.generation || history != expected.RetainedPrefix.HistoryDigest {
			remote = append(remote, p)
			continue
		}
		var old consumerEmptyISRReplayPartition
		f.consumerPartitionWitnessMu.RLock()
		witness := f.consumerPartitionWitnesses[p]
		var witnessInput consumerEmptyISRReplayPartition
		var witnessPrefix disk.RetainedPrefix
		if witness != nil && !witness.revoked {
			witnessInput, witnessPrefix = witness.input, *witness.proof.RetainedPrefix
		}
		f.consumerPartitionWitnessMu.RUnlock()
		if witnessInput.partition != nil && input.sameCut(witnessInput) {
			old = witnessInput
			result.retained[p] = witnessPrefix
		} else if previous != nil && p < len(previous.reader.partitions) {
			old = previous.reader.partitions[p]
			if input.sameCut(old) && previous.history[p] == history {
				if retained, ok := previous.retained[p]; ok {
					result.retained[p] = retained
				}
			}
		}
		reader.partitions[p] = input
		if err := reader.validatePartition(p, old); err != nil {
			return nil, err
		}
		if reader.partitions[p].rawDigest != expected.ConsumerHistory.ReplayDigest {
			return nil, fmt.Errorf("%w: local raw transaction witness differs from certified partition", errConsumerEmptyISRConflict)
		}
	}
	if len(remote) > 0 {
		if provider == nil {
			return nil, errConsumerEmptyISRCoverage
		}
		staged, err := provider(ctx, metadata, certificate, remote)
		if err != nil {
			return nil, err
		}
		if staged == nil {
			return nil, errConsumerEmptyISRCoverage
		}
		defer func() {
			if err := staged.Close(); err != nil {
				result, resultErr = nil, errors.Join(resultErr, err)
			}
		}()
		reader.remote = staged
		for _, p := range remote {
			identity, err := staged.ConsumerHistoryIdentity(p)
			if err != nil || identity == "" {
				return nil, errConsumerEmptyISRCoverage
			}
			reader.partitions[p].remoteIdentity = identity
			if previous != nil && previous.distributed && previous.txn == txn && previous.decision == decision &&
				p < len(previous.reader.partitions) && previous.reader.partitions[p].remoteIdentity == identity &&
				previous.reader.partitions[p].rawDigest == certificate.Partitions[p][0].ConsumerHistory.ReplayDigest {
				reader.partitions[p].rawDigest = previous.reader.partitions[p].rawDigest
				metrics.ConsumerEmptyISRReplayCache.WithLabelValues("remote_partition_reused").Inc()
				continue
			}
			witness := coordinator.NewConsumerEmptyISRRawWitness()
			end := metadata[p].CommittedHWM
			for offset := uint64(0); offset < end; {
				messages, err := staged.ReadRawConsumerHistory(p, offset, 256)
				if err != nil {
					return nil, err
				}
				if len(messages) == 0 {
					break
				}
				bytes := 0
				for _, message := range messages {
					if message.Offset < offset || message.Offset >= end {
						return nil, errConsumerEmptyISRStrictReplay
					}
					visible, err := staged.ConsumerRawVisible(p, message)
					if err != nil {
						return nil, err
					}
					if err := witness.Observe(message, message.TransactionalID != "" && visible); err != nil {
						return nil, errConsumerEmptyISRStrictReplay
					}
					offset = message.Offset + 1
					bytes += len(message.Payload) + len(message.Key) + 512
				}
				if err := reader.pace(len(messages), bytes); err != nil {
					return nil, err
				}
			}
			raw, err := witness.Digest(end)
			if err != nil || raw != certificate.Partitions[p][0].ConsumerHistory.ReplayDigest {
				return nil, fmt.Errorf("%w: staged raw transaction witness differs from certified partition", errConsumerEmptyISRConflict)
			}
			reader.partitions[p].rawDigest = raw
			metrics.ConsumerEmptyISRReplayCache.WithLabelValues("remote_partition_full").Inc()
		}
	}
	vector, err := certificate.historyVector()
	if err != nil {
		return nil, err
	}
	reuse := previous != nil && previous.distributed && previous.txn == txn && previous.decision == decision &&
		previous.proof.HistoryVectorDigest == vector && len(previous.reader.partitions) == len(reader.partitions) && cd.CheckEmptyISRReplayWork(previous.work)
	if reuse {
		for p, input := range reader.partitions {
			old := previous.reader.partitions[p]
			reuse = reuse && input.sameCut(old) && input.rawDigest == old.rawDigest && input.remoteIdentity == old.remoteIdentity
		}
	}
	var replay string
	if reuse {
		replay = previous.proof.ReplayDigest
		reader.replayReused = true
		metrics.ConsumerEmptyISRReplayCache.WithLabelValues("replay_reused").Inc()
	} else {
		replay, err = work.EmptyISRReplayDigest(reader)
		if err != nil {
			return nil, errConsumerEmptyISRStrictReplay
		}
		raw := make([]string, len(metadata))
		for p := range raw {
			raw[p] = reader.partitions[p].rawDigest
		}
		replay, err = digestEmptyISRValue(struct {
			ConsumerState string
			RawWitnesses  []string
		}{replay, raw})
	}
	// The full replay digest is reusable only for the exact same local
	// generations, detached raw stores, and receiver visibility baseline.
	if err != nil {
		return nil, err
	}
	var id [32]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	result.proof = ConsumerEmptyISRProof{AuthorityDigest: authority, HistoryVectorDigest: vector, ReplayDigest: replay, LocalWitnessID: hex.EncodeToString(id[:])}
	if err := f.checkConsumerEmptyISRReplay(ctx, result); err != nil {
		return nil, err
	}
	// The detached reader is needed only for strict replay. The certificate
	// and current transaction/authority tokens fence the immutable result.
	reader.remote = nil
	// Share the global replay cache's immutable decoded slices with local
	// source witnesses. A completed proof retains at most one cache budget;
	// witnesses still retain their durable digest when a page must stream.
	f.consumerPartitionWitnessMu.Lock()
	for p, witness := range f.consumerPartitionWitnesses {
		if p < len(reader.partitions) {
			input := reader.partitions[p]
			if input.sameCut(witness.input) && input.rawDigest == witness.input.rawDigest {
				witness.input.raw, witness.input.visible = input.raw, input.visible
				witness.input.cached, witness.input.cacheBytes = input.cached, input.cacheBytes
				continue
			}
		}
		witness.input.raw, witness.input.visible, witness.input.cached, witness.input.cacheBytes = nil, nil, false, 0
	}
	f.consumerPartitionWitnessMu.Unlock()
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_reused").Add(float64(reader.reused))
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_suffix").Add(float64(reader.suffix))
	metrics.ConsumerEmptyISRReplayCache.WithLabelValues("partition_full").Add(float64(len(metadata) - len(remote) - reader.reused - reader.suffix))
	return result, nil
}

// Capture the receiver-wide transaction decision generation in addition to
// local partition visibility. A remote lease has no local visibility token.
func (f *BrokerFSM) checkDistributedReplayDecisionLocked(result *consumerEmptyISRReplayResult) bool {
	if !result.distributed {
		return true
	}
	if f.consumerPartitionCertificateLocked(result.proof.AuthorityDigest) == nil || f.txn != result.txn {
		return false
	}
	if f.txn == nil {
		return true
	}
	generation, ok := f.txn.TryCaptureTransactionDecisionGeneration()
	return ok && generation == result.decision
}
