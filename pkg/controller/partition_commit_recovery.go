package controller

import (
	"context"
	"errors"
	"fmt"
	"math"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/pkg/wire"
)

// Bound each recovery page before JSON framing by the internal command router.
const partitionRecoveryPageBytes = wire.MaxFramePayload / 8

type recoveryReplica struct {
	request partitioncommit.WitnessRequest
	broker  *fsm.BrokerInfo
	reply   partitioncommit.RecoveryReply
}

type measuredCommitPrefix struct{ *topic.Partition }

func (p measuredCommitPrefix) CommitPrefixContext(ctx context.Context, start, end uint64) (disk.RetainedPrefixResult, error) {
	proof, hashed, err := p.MeasureCommitPrefixContext(ctx, start, end)
	metrics.RecordRecoveryWork(metrics.RecoveryPartitionCommit, metrics.RecoveryCanonicalHashBytes, hashed)
	return proof, err
}

func commitRecoveryPrefix(ctx context.Context, p *topic.Partition, start, end uint64) (partitioncommit.Boundary, error) {
	cut, content, err := partitioncommit.ReadAppendedBoundary(ctx, measuredCommitPrefix{p}, start, end)
	if err != nil {
		return cut, err
	}
	return cut, p.CheckReplicaContentGeneration(ctx, content)
}

func handleCommitRecovery(ctx context.Context, state *fsm.BrokerFSM, p *topic.Partition, request partitioncommit.WitnessRequest) (partitioncommit.RecoveryReply, error) {
	var result partitioncommit.RecoveryReply
	evidence, err := state.FenceCommitRecovery(request)
	if err != nil {
		return result, err
	}
	operation := request.Recovery
	switch operation.Operation {
	case partitioncommit.RecoveryProbe:
		result.Evidence = evidence
		result.FirstOffset, result.Offset = p.GetFirstOffset(), p.NextOffset()
		// Compare the original digest wherever its full interval still
		// exists. A replica missing data may report its durable obligation.
		if saved := evidence.Boundary; result.FirstOffset <= saved.Start && saved.End <= result.Offset {
			actual, err := commitRecoveryPrefix(ctx, p, saved.Start, saved.End)
			if err != nil {
				return result, err
			}
			if actual != saved {
				return result, partitioncommit.ErrConflict
			}
		}
	case partitioncommit.RecoveryFetch:
		target := request.Evidence.Boundary
		actual, err := commitRecoveryPrefix(ctx, p, target.Start, target.End)
		if err != nil {
			return result, err
		}
		if actual != target {
			return result, partitioncommit.ErrConflict
		}
		prefix, err := commitRecoveryPrefix(ctx, p, operation.Prefix.Start, operation.Prefix.End)
		if err != nil {
			return result, err
		}
		if prefix != operation.Prefix || prefix.End >= target.End {
			return result, partitioncommit.ErrConflict
		}
		page, err := readCommitRecoveryPage(ctx, p, prefix.End, target.End)
		if err != nil {
			return result, err
		}
		result.Messages = page
		result.Offset = page[len(page)-1].Offset + 1
	case partitioncommit.RecoveryAppend:
		if err := appendCommitRecoveryPage(ctx, state, p, request); err != nil {
			return result, err
		}
		result.Offset = p.NextOffset()
	default:
		return result, partitioncommit.ErrFenced
	}
	return result, state.CheckCommitRecovery(request)
}

func readCommitRecoveryPage(ctx context.Context, p *topic.Partition, start, end uint64) ([]types.Message, error) {
	page, err := p.ReadReplicaRetainedPage(ctx, start, end, fsm.MaxReplicaCatchupRecords, partitionRecoveryPageBytes)
	if errors.Is(err, disk.ErrRetainedPageLimit) {
		// Preserve the existing single-record wire limit for large records.
		page, err = p.ReadReplicaRetainedPage(ctx, start, end, 1, wire.MaxFramePayload)
	}
	if err != nil {
		return nil, err
	}
	if err := p.CheckReplicaContentGeneration(ctx, page.ContentGeneration); err != nil {
		return nil, err
	}
	if page.Compacted || !validCommitRecoveryPage(page.Messages, start, end) {
		return nil, partitioncommit.ErrConflict
	}
	metrics.RecordRecoveryWork(metrics.RecoveryPartitionCommit, metrics.RecoveryDecodedFrames, uint64(len(page.Messages)))
	return page.Messages, nil
}

func validCommitRecoveryPage(messages []types.Message, start, end uint64) bool {
	if start >= end || len(messages) == 0 || len(messages) > fsm.MaxReplicaCatchupRecords || uint64(len(messages)) > end-start {
		return false
	}
	for idx, record := range messages {
		if record.Offset != start+uint64(idx) { // #nosec G115 -- a slice index is non-negative and the page fits in end-start.
			return false
		}
	}
	return true
}

func appendCommitRecoveryPage(ctx context.Context, state *fsm.BrokerFSM, p *topic.Partition, request partitioncommit.WitnessRequest) error {
	prefix := request.Recovery.Prefix
	if prefix.End != p.NextOffset() || !validCommitRecoveryPage(request.Recovery.Messages, prefix.End, request.Evidence.Boundary.End) {
		return partitioncommit.ErrConflict
	}
	actual, content, err := partitioncommit.ReadAppendedBoundary(ctx, measuredCommitPrefix{p}, prefix.Start, prefix.End)
	if err != nil {
		return err
	}
	if actual != prefix {
		return partitioncommit.ErrConflict
	}
	return state.WithCommitRecoveryAppend(ctx, request, p, func() error {
		release, err := p.BeginReplicationMutationContext(ctx)
		if err != nil {
			return err
		}
		defer release()
		if p.NextOffset() != prefix.End {
			return partitioncommit.ErrFenced
		}
		if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
			return err
		}
		return p.ReplicaAppendWithMode(request.Recovery.Messages, true)
	})
}

// recoverPartitionCommitBoundary first fences every current ISR member. A
// surviving, valid receipt bounds possibly acknowledged data even if its owner
// needs a repair. Nothing is exposed until all current members certify the cut.
func (ch *CommandHandler) recoverPartitionCommitBoundary(ctx context.Context, state *fsm.BrokerFSM, name string, p *topic.Partition, meta *fsm.PartitionMetadata, definition *topic.Definition, snapshot clusterController.PartitionReplicationSnapshot) (partitioncommit.Evidence, error) {
	var highest partitioncommit.Evidence
	ctx, cancel := context.WithTimeout(ctx, DefaultFSMApplyTimeout)
	defer cancel()
	leaderID := ch.Cluster.BrokerID()
	key := partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: p.ID()}
	generation := fsm.PartitionCommitGeneration(meta)
	request := partitioncommit.WitnessRequest{
		Topic: name, Partition: key, Leader: leaderID, LocalCommit: true,
		SourceIncarnation: ch.Cluster.BrokerIncarnationID(), Evidence: partitioncommit.Evidence{Generation: generation},
		Recovery: &partitioncommit.RecoveryExchange{Operation: partitioncommit.RecoveryProbe},
	}
	replicas := make([]recoveryReplica, 0, len(snapshot.ISR))
	var commonStart uint64
	minimumEnd := uint64(math.MaxUint64)
	for _, id := range snapshot.ISR {
		broker := state.GetBroker(id)
		if broker == nil {
			return highest, partitioncommit.ErrFenced
		}
		request.Target = partitioncommit.Replica{ID: id, Incarnation: broker.IncarnationID}
		var reply partitioncommit.RecoveryReply
		var err error
		if id == leaderID {
			reply, err = handleCommitRecovery(ctx, state, p, request)
		} else {
			reply, err = ch.Cluster.ExchangeCommitRecovery(ctx, broker.Addr, request)
		}
		if err != nil {
			return highest, err
		}
		cut := reply.Evidence.Boundary
		if reply.Evidence.Generation != generation || cut.End < meta.CommittedHWM ||
			reply.FirstOffset > reply.Offset || reply.FirstOffset > cut.End {
			return highest, partitioncommit.ErrFenced
		}
		commonStart = max(commonStart, reply.FirstOffset, cut.Start)
		minimumEnd = min(minimumEnd, cut.End)
		if highest.Generation == (partitioncommit.Generation{}) || reply.Evidence.Boundary.End > highest.Boundary.End {
			highest = reply.Evidence
		}
		replicas = append(replicas, recoveryReplica{request: request, broker: broker, reply: reply})
	}
	if highest.Generation != generation || highest.Boundary.End < p.GetHWM() {
		return highest, partitioncommit.ErrRegression
	}
	// Retention may retire an already committed prefix, but may not move the
	// proof's start past any outstanding durable commit obligation or the
	// contiguous local data needed to repair a short replica.
	if commonStart > minimumEnd || commonStart < p.GetFirstOffset() {
		return highest, partitioncommit.ErrRetiredPrefix
	}
	for _, replica := range replicas {
		if replica.reply.Offset < commonStart {
			return highest, partitioncommit.ErrConflict
		}
	}
	if p.NextOffset() < highest.Boundary.End {
		if err := ch.fetchCommitRecoverySuffix(ctx, state, p, highest, commonStart, replicas); err != nil {
			return highest, err
		}
	}

	// Recheck every old receipt that the leader can still reconstruct.
	// Retired prefixes are replaced only by exact, synced agreement from
	// the entire current ISR, at the original maximum committed end.
	localStart := p.GetFirstOffset()
	if localStart > commonStart {
		return highest, partitioncommit.ErrRetiredPrefix
	}
	verified := make(map[partitioncommit.Boundary]bool, len(replicas))
	for _, replica := range replicas {
		cut := replica.reply.Evidence.Boundary
		if cut.Start < localStart || verified[cut] {
			continue
		}
		actual, err := commitRecoveryPrefix(ctx, p, cut.Start, cut.End)
		if err != nil {
			return highest, err
		}
		if actual != cut {
			return highest, partitioncommit.ErrConflict
		}
		verified[cut] = true
	}
	if highest.Boundary.Start != commonStart {
		reanchored, err := commitRecoveryPrefix(ctx, p, commonStart, highest.Boundary.End)
		if err != nil {
			return highest, err
		}
		highest.Boundary = reanchored
	}
	for _, replica := range replicas {
		if replica.broker.ID != leaderID && replica.reply.Offset < highest.Boundary.End {
			if err := ch.repairCommitRecoveryReplica(ctx, p, highest, replica); err != nil {
				return highest, err
			}
		}
	}
	// The exact witness synchronizes the recovered data on every ISR member
	// before any caller can publish its watermark.
	request.Recovery = nil
	request.RequireExact = true
	request.Evidence = highest
	release, err := p.BeginReplicationMutationContext(ctx)
	if err != nil {
		return highest, err
	}
	defer release()
	err = ch.replicateCommitEvidence(ctx, state, partitionReplicationTask{
		topic: name, partition: p.ID(), partitionRef: p, snapshot: snapshot,
	}, request)
	return highest, err
}

func (ch *CommandHandler) fetchCommitRecoverySuffix(ctx context.Context, state *fsm.BrokerFSM, p *topic.Partition, target partitioncommit.Evidence, commonStart uint64, replicas []recoveryReplica) error {
	for p.NextOffset() < target.Boundary.End {
		start := p.NextOffset()
		prefix, err := commitRecoveryPrefix(ctx, p, commonStart, start)
		if err != nil {
			return err
		}
		lastErr := partitioncommit.ErrUnknown
		for _, source := range replicas {
			if source.broker.ID == ch.Cluster.BrokerID() || source.reply.Offset < target.Boundary.End {
				continue
			}
			request := source.request
			request.Evidence = target
			request.Recovery = &partitioncommit.RecoveryExchange{Operation: partitioncommit.RecoveryFetch, Prefix: prefix}
			reply, err := ch.Cluster.ExchangeCommitRecovery(ctx, source.broker.Addr, request)
			if err != nil {
				lastErr = err
				continue
			}
			if !validCommitRecoveryPage(reply.Messages, start, target.Boundary.End) {
				lastErr = partitioncommit.ErrConflict
				continue
			}
			request.Target = partitioncommit.Replica{ID: ch.Cluster.BrokerID(), Incarnation: ch.Cluster.BrokerIncarnationID()}
			request.Recovery = &partitioncommit.RecoveryExchange{Operation: partitioncommit.RecoveryAppend, Prefix: prefix, Messages: reply.Messages}
			if err := appendCommitRecoveryPage(ctx, state, p, request); err != nil {
				return err
			}
			break
		}
		if p.NextOffset() <= start {
			return fmt.Errorf("verified partition recovery suffix unavailable at %d: %w", start, lastErr)
		}
	}
	return nil
}

func (ch *CommandHandler) repairCommitRecoveryReplica(ctx context.Context, p *topic.Partition, target partitioncommit.Evidence, replica recoveryReplica) error {
	for start := replica.reply.Offset; start < target.Boundary.End; {
		prefix, err := commitRecoveryPrefix(ctx, p, target.Boundary.Start, start)
		if err != nil {
			return err
		}
		page, err := readCommitRecoveryPage(ctx, p, start, target.Boundary.End)
		if err != nil {
			return err
		}
		request := replica.request
		request.Evidence = target
		request.Recovery = &partitioncommit.RecoveryExchange{Operation: partitioncommit.RecoveryAppend, Prefix: prefix, Messages: page}
		reply, err := ch.Cluster.ExchangeCommitRecovery(ctx, replica.broker.Addr, request)
		if err != nil {
			return err
		}
		if expected := page[len(page)-1].Offset + 1; reply.Offset != expected {
			return partitioncommit.ErrFenced
		}
		start = reply.Offset
	}
	return nil
}
