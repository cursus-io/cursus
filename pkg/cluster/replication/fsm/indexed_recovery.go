package fsm

import (
	"context"
	"errors"
	"fmt"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/util"
)

// ErrReplicaBootstrapRequired means retained histories have no comparable anchor.
// It never authorizes truncation or an empty-log reset.
var ErrReplicaBootstrapRequired = errors.New("replica bootstrap required: no common retained prefix")

func addReplicaRecoveryProofContext(ctx context.Context, partition *topic.Partition, request *ReplicaCatchupRequest, receiver, source BrokerInfo, inISR bool, definition *topic.Definition) error {
	release, err := partition.BeginReplicationMutationContext(ctx)
	if err != nil {
		return err
	}
	defer release()
	witness, err := partition.CaptureReplicaRequestWitness(ctx, request.NextOffset)
	if err != nil {
		return err
	}
	if err := addReplicaRecoveryChallengeContext(ctx, partition, request, receiver, source, inISR, definition); err != nil {
		return err
	}
	if err := partition.ValidateReplicaRequestWitness(ctx, witness, request.NextOffset); err != nil {
		return err
	}
	request.LocalWitness = witness
	return nil
}

func addReplicaRecoveryChallengeContext(ctx context.Context, partition *topic.Partition, request *ReplicaCatchupRequest, receiver, source BrokerInfo, inISR bool, definition *topic.Definition) error {
	if !inISR && receiver.RecoveryProtocol >= BootstrapRecoveryProtocolVersion && source.RecoveryProtocol >= BootstrapRecoveryProtocolVersion {
		return addCapableReplicaChallenge(ctx, partition, request, definition)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := addPreviousReplicaRecord(partition, request); err != nil {
		return err
	}
	if inISR || receiver.RecoveryProtocol < IndexedRecoveryProtocolVersion || source.RecoveryProtocol < IndexedRecoveryProtocolVersion || config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact) {
		return nil
	}
	proofs, err := partition.ReplicaLineageCandidates(request.NextOffset)
	if err != nil {
		return err
	}
	request.RecoveryProtocol = IndexedRecoveryProtocolVersion
	request.PrefixCandidates = proofs
	return nil
}

func addCapableReplicaChallenge(ctx context.Context, partition *topic.Partition, request *ReplicaCatchupRequest, definition *topic.Definition) error {
	compacted := config.HasCleanupPolicy(definition.Policy.CleanupPolicy, config.CleanupPolicyCompact)
	if !compacted {
		proofs, err := partition.ReplicaLineageCandidatesContext(ctx, request.NextOffset)
		if err == nil {
			request.RecoveryProtocol, request.PrefixCandidates = IndexedRecoveryProtocolVersion, proofs
			return addPreviousReplicaRecordContext(ctx, partition, request)
		}
		if !errors.Is(err, disk.ErrLineageUnsupported) {
			return err
		}
	}
	anchor, err := partition.ReplicaFirstOffsetContext(ctx)
	if err != nil {
		return err
	}
	proof, err := partition.ReplicaRetainedPrefixContext(ctx, anchor, request.NextOffset)
	if err != nil {
		return err
	}
	if !compacted && !proof.UsedMarkedAuthority {
		return fmt.Errorf("unsupported lineage lacks marked retained authority")
	}
	if request.Topic == config.ConsumerOffsetsTopicName && proof.UsedMarkedAuthority {
		digest, generation, err := partition.ReplicaConsumerHistoryDigest(ctx, anchor, request.NextOffset)
		if err != nil && !errors.Is(err, disk.ErrConsumerHistoryProofUnavailable) {
			return err
		}
		if err == nil {
			if generation != proof.ContentGeneration {
				return disk.ErrStaleContentGeneration
			}
			proof.Proof.HistoryDigest = digest
		}
	}
	request.RecoveryProtocol, request.RetainedPrefix = BootstrapRecoveryProtocolVersion, &proof.Proof
	request.PrefixCandidates, request.PreviousRecordDigest, request.PreviousLeaderEpoch = nil, "", 0
	return nil
}

func addPreviousReplicaRecordContext(ctx context.Context, partition *topic.Partition, request *ReplicaCatchupRequest) error {
	first, err := partition.ReplicaFirstOffsetContext(ctx)
	if err != nil {
		return err
	}
	if request.NextOffset == 0 || request.NextOffset <= first {
		return nil
	}
	page, err := partition.ReadReplicaRetainedPage(ctx, request.NextOffset-1, request.NextOffset, 1, util.MaxMessageSize)
	if err != nil {
		return err
	}
	if len(page.Messages) != 1 || page.Messages[0].Offset != request.NextOffset-1 {
		return fmt.Errorf("previous replica record is unavailable")
	}
	message := page.Messages[0]
	message.Topic, message.Partition = "", 0
	request.PreviousLeaderEpoch = message.LeaderEpoch
	request.PreviousRecordDigest, err = replicaRecordDigest(message)
	return err
}

func validateReplicaRecoveryRequest(request ReplicaCatchupRequest, source, receiver BrokerInfo, meta PartitionMetadata) error {
	if request.RecoveryProtocol != BootstrapRecoveryProtocolVersion && request.RetainedPrefix != nil {
		return fmt.Errorf("unexpected retained prefix in recovery request")
	}
	switch request.RecoveryProtocol {
	case 0:
		if len(request.PrefixCandidates) != 0 {
			return fmt.Errorf("unexpected indexed proofs in legacy recovery request")
		}
		return nil
	case IndexedRecoveryProtocolVersion:
		if source.RecoveryProtocol < IndexedRecoveryProtocolVersion || receiver.RecoveryProtocol < IndexedRecoveryProtocolVersion {
			return fmt.Errorf("indexed recovery capability is not mutual")
		}
		if containsString(meta.ISR, request.BrokerID) {
			return fmt.Errorf("indexed recovery receiver must be outside ISR")
		}
		if len(request.PrefixCandidates) == 0 || len(request.PrefixCandidates) > 64 {
			return fmt.Errorf("invalid indexed recovery candidate count")
		}
		exact := false
		start := request.PrefixCandidates[0].StartOffset
		for _, prefix := range request.PrefixCandidates {
			if prefix.StartOffset != start || prefix.EndOffset < prefix.StartOffset || prefix.EndOffset > request.NextOffset || len(prefix.Digest) != 64 {
				return fmt.Errorf("invalid indexed recovery prefix")
			}
			if prefix.EndOffset == request.NextOffset {
				exact = true
			}
		}
		if !exact {
			return fmt.Errorf("indexed recovery exact-tail proof is missing")
		}
		return nil
	case BootstrapRecoveryProtocolVersion:
		if source.RecoveryProtocol < BootstrapRecoveryProtocolVersion || receiver.RecoveryProtocol < BootstrapRecoveryProtocolVersion {
			return fmt.Errorf("retained recovery capability is not mutual")
		}
		if containsString(meta.ISR, request.BrokerID) {
			return fmt.Errorf("retained recovery receiver must be outside ISR")
		}
		if len(request.PrefixCandidates) != 0 || request.PreviousRecordDigest != "" || request.PreviousLeaderEpoch != 0 || !validRetainedPrefix(request.RetainedPrefix) || request.RetainedPrefix.End != request.NextOffset {
			return fmt.Errorf("invalid retained recovery challenge")
		}
		if request.RetainedPrefix.HistoryDigest != "" && request.Topic != config.ConsumerOffsetsTopicName {
			return fmt.Errorf("unexpected consumer history continuity proof")
		}
		return nil
	default:
		return fmt.Errorf("%w: recovery protocol %d", ErrUnsupportedRecoveryProtocol, request.RecoveryProtocol)
	}
}

func (f *BrokerFSM) replicaRecoveryPartition(name string, id int) (*topic.Partition, error) {
	f.mu.RLock()
	tm := f.tm
	f.mu.RUnlock()
	if tm == nil {
		return nil, fmt.Errorf("topic manager is unavailable")
	}
	local := tm.GetTopic(name)
	if local == nil {
		return nil, fmt.Errorf("topic %s is unavailable", name)
	}
	return local.GetPartition(id)
}

// ValidateReplicaRecoveryMode checks additive fields before any local mutation.
func ValidateReplicaRecoveryMode(batch ReplicaCatchupBatch) error {
	if batch.RecoveryProtocol != BootstrapRecoveryProtocolVersion && (batch.RetainedPrefix != nil || batch.MatchedRetainedPrefix != nil) {
		return fmt.Errorf("unexpected retained fields in recovery response")
	}
	if len(batch.HistoryGaps) != 0 && (batch.RecoveryProtocol != BootstrapRecoveryProtocolVersion ||
		batch.Topic != config.ConsumerOffsetsTopicName || batch.RetainedPrefix == nil || batch.RetainedPrefix.HistoryDigest == "" ||
		!batch.Compacted || batch.BootstrapRequired || batch.EndOffset <= batch.StartOffset ||
		batch.EndOffset-batch.StartOffset > disk.MaxConsumerHistoryPageOffsets || len(batch.HistoryGaps) > disk.MaxConsumerHistoryPageOffsets) {
		return fmt.Errorf("unexpected consumer history gaps in recovery response")
	}
	switch batch.RecoveryProtocol {
	case 0:
		if batch.MatchedPrefix != nil || batch.BootstrapRequired {
			return fmt.Errorf("unexpected indexed fields in legacy recovery response")
		}
	case IndexedRecoveryProtocolVersion:
		if batch.Compacted {
			return fmt.Errorf("indexed recovery does not support compacted batches")
		}
		if batch.BootstrapRequired {
			if batch.MatchedPrefix != nil || batch.TruncateTo != nil || len(batch.Messages) != 0 || batch.Verified || batch.EndOffset != batch.StartOffset {
				return fmt.Errorf("invalid bootstrap-required response")
			}
			return ErrReplicaBootstrapRequired
		}
		prefix := batch.MatchedPrefix
		if prefix == nil || prefix.StartOffset > prefix.EndOffset || prefix.EndOffset > batch.CommittedHWM || len(prefix.Digest) != 64 {
			return fmt.Errorf("invalid matched recovery prefix")
		}
		if batch.TruncateTo != nil {
			if prefix.EndOffset != *batch.TruncateTo {
				return fmt.Errorf("rollback is not bound to matched prefix")
			}
		} else if prefix.EndOffset != batch.StartOffset {
			return fmt.Errorf("catch-up is not bound to exact prefix")
		}
		endOffset := batch.EndOffset
		if endOffset == 0 && len(batch.Messages) > 0 {
			endOffset = batch.Messages[len(batch.Messages)-1].Offset + 1
		}
		if batch.TruncateTo == nil && endOffset == batch.CommittedHWM && !batch.Verified {
			return fmt.Errorf("replica catch-up completed without prefix verification")
		}
	case BootstrapRecoveryProtocolVersion:
		if batch.MatchedPrefix != nil || batch.TruncateTo != nil || !validRetainedPrefix(batch.RetainedPrefix) || batch.RetainedPrefix.End != batch.StartOffset {
			return fmt.Errorf("invalid retained recovery response")
		}
		if batch.RetainedPrefix.HistoryDigest != "" && batch.Topic != config.ConsumerOffsetsTopicName {
			return fmt.Errorf("unexpected consumer history continuity proof")
		}
		if batch.BootstrapRequired {
			if batch.MatchedRetainedPrefix != nil || len(batch.Messages) != 0 || batch.Verified || batch.Compacted || batch.EndOffset != batch.StartOffset {
				return fmt.Errorf("invalid retained bootstrap-required response")
			}
			return ErrReplicaBootstrapRequired
		}
		if !validRetainedPrefix(batch.MatchedRetainedPrefix) || *batch.MatchedRetainedPrefix != *batch.RetainedPrefix || batch.StartOffset > batch.CommittedHWM {
			return fmt.Errorf("retained recovery match differs from challenge")
		}
		if batch.Verified != (batch.EndOffset == batch.CommittedHWM) {
			return fmt.Errorf("retained recovery verification does not match committed boundary")
		}
	default:
		return fmt.Errorf("%w: recovery protocol %d", ErrUnsupportedRecoveryProtocol, batch.RecoveryProtocol)
	}
	return nil
}

// WithReplicaRecoveryFence prevents Raft changes between validation and recovery
// mutation. Release f.mu before callbacks: rebuilding derived state can read FSM.
// Acquire controller lifecycle/write gates first, then this fence, then partition
// reconciliation locks. Existing controller writes can await Raft while gated.
func (f *BrokerFSM) WithReplicaRecoveryFence(batch ReplicaCatchupBatch, apply func() error) error {
	return f.withReplicaRecoveryFence(nil, batch, apply)
}

// WithReplicaRequestRecoveryFence additionally admits append-only ISR catch-up
// when the original local request still describes the current replica authority.
func (f *BrokerFSM) WithReplicaRequestRecoveryFence(request ReplicaCatchupRequest, batch ReplicaCatchupBatch, apply func() error) error {
	return f.withReplicaRecoveryFence(&request, batch, apply)
}

func (f *BrokerFSM) withReplicaRecoveryFence(request *ReplicaCatchupRequest, batch ReplicaCatchupBatch, apply func() error) error {
	if err := ValidateReplicaRecoveryMode(batch); err != nil {
		return err
	}
	f.transitionMu.Lock()
	defer f.transitionMu.Unlock()
	f.materializationMu.Lock()
	defer f.materializationMu.Unlock()
	f.mu.RLock()
	meta := f.partitionMetadata[fmt.Sprintf("%s-%d", batch.Topic, batch.Partition)]
	source := f.brokers[batch.SourceBroker]
	receiver := f.brokers[batch.BrokerID]
	valid := meta != nil && meta.CommittedHWMKnown && meta.Leader == batch.Leader && meta.LeaderEpoch == batch.LeaderEpoch && meta.LifecycleEpoch == batch.LifecycleEpoch && (meta.LocalCommit || meta.CommittedHWM >= batch.CommittedHWM) && containsString(meta.Replicas, batch.BrokerID) && containsString(meta.Replicas, batch.SourceBroker) && containsString(meta.ISR, batch.SourceBroker) && source != nil && source.Status == "active" && receiver != nil && receiver.Status == "active"
	localCommit := valid && meta.LocalCommit
	if localCommit {
		valid = request != nil && request.LocalCommit && batch.SourceBroker == meta.Leader && !containsString(meta.ISR, batch.BrokerID)
	}
	inISR := valid && containsString(meta.ISR, batch.BrokerID)
	if inISR {
		// A restarted follower can retain ISR membership while missing a
		// committed suffix. Permit its ordinary append-only catch-up; replacing
		// or truncating history still requires leaving ISR first.
		valid = request != nil && request.localAuthority != nil &&
			batch.RecoveryProtocol == 0 && batch.TruncateTo == nil && !batch.Compacted
	}
	if valid && batch.RecoveryProtocol == IndexedRecoveryProtocolVersion {
		valid = !containsString(meta.ISR, batch.BrokerID) && source.RecoveryProtocol >= IndexedRecoveryProtocolVersion && receiver.RecoveryProtocol >= IndexedRecoveryProtocolVersion
	}
	if valid && batch.RecoveryProtocol == BootstrapRecoveryProtocolVersion {
		valid = source.RecoveryProtocol >= BootstrapRecoveryProtocolVersion && receiver.RecoveryProtocol >= BootstrapRecoveryProtocolVersion
	}
	f.mu.RUnlock()
	if valid && localCommit {
		valid = f.validateReplicaRequestAuthority(*request) == nil
	}
	if valid && inISR {
		current, exists := f.replicaRequestState(batch.BrokerID, batch.Topic, batch.Partition)
		valid = exists && containsString(request.localAuthority.meta.ISR, batch.BrokerID) &&
			request.localAuthority.same(current, false)
	}
	if !valid {
		return fmt.Errorf("replica recovery fence changed")
	}
	return apply()
}
