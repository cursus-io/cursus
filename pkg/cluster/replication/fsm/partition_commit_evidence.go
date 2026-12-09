package fsm

import (
	"context"
	"errors"
	"fmt"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/util"
)

// SetPartitionCommitStore is called before the Raft instance begins replay.
func (f *BrokerFSM) SetPartitionCommitStore(brokerID string, store *partitioncommit.Store) {
	f.partitionCommitBroker = brokerID
	f.partitionCommitStore = store
}

func (f *BrokerFSM) ReadLocalCommitEvidence(partition partitioncommit.Partition) (partitioncommit.Evidence, error) {
	if f.partitionCommitStore == nil {
		return partitioncommit.Evidence{}, partitioncommit.ErrUnknown
	}
	return f.partitionCommitStore.Read(partition)
}

func (f *BrokerFSM) HasPartitionCommitStore() bool {
	return f.partitionCommitStore != nil
}

func PartitionCommitGeneration(meta *PartitionMetadata) partitioncommit.Generation {
	leaderEpoch, _ := util.SafeIntToUint64(meta.LeaderEpoch)
	return partitioncommit.Generation{
		LifecycleEpoch: meta.LifecycleEpoch,
		LeaderEpoch:    leaderEpoch,
		ISRRevision:    max(1, meta.ISRRevision),
	}
}

// RecordCommitEvidence verifies and persists a replica's receipt. On legacy
// partitions, the receipt cannot exceed the HWM recorded by Raft.
func (f *BrokerFSM) RecordCommitEvidence(ctx context.Context, name string, p *topic.Partition, request partitioncommit.WitnessRequest) (partitioncommit.Evidence, error) {
	var empty partitioncommit.Evidence
	if f.partitionCommitStore == nil {
		return empty, partitioncommit.ErrUnknown
	}
	check := func() error {
		meta, definition := f.GetLeaderElectionState(name, p.ID())
		if meta == nil || definition == nil {
			return partitioncommit.ErrAuthorityPending
		}
		generation := PartitionCommitGeneration(meta)
		if definition.InstanceID == request.Partition.TopicInstanceID &&
			(generation.LifecycleEpoch < request.Evidence.Generation.LifecycleEpoch ||
				generation.LeaderEpoch < request.Evidence.Generation.LeaderEpoch ||
				(meta.LocalCommit && generation.ISRRevision < request.Evidence.Generation.ISRRevision)) {
			return partitioncommit.ErrAuthorityPending
		}
		inISR := containsString(meta.ISR, request.Target.ID)
		if request.Readmission {
			source := f.GetBroker(request.Leader)
			if !request.LocalCommit || !meta.LocalCommit || inISR || source == nil || !source.PartitionLocalReadmission ||
				source.Status != "active" || request.SourceIncarnation == "" || source.IncarnationID != request.SourceIncarnation ||
				p.NextOffset() != request.Evidence.Boundary.End || p.GetHWM() != request.Evidence.Boundary.End {
				return partitioncommit.ErrFenced
			}
		}
		if request.Partition.ID != p.ID() ||
			definition.InstanceID == "" || definition.InstanceID != request.Partition.TopicInstanceID ||
			meta.Leader != request.Leader || generation.LifecycleEpoch != request.Evidence.Generation.LifecycleEpoch ||
			generation.LeaderEpoch != request.Evidence.Generation.LeaderEpoch ||
			(meta.LocalCommit && generation.ISRRevision != request.Evidence.Generation.ISRRevision) ||
			!meta.CommittedHWMKnown || (!inISR && !request.Readmission) ||
			!containsString(meta.Replicas, request.Target.ID) {
			return partitioncommit.ErrFenced
		}
		broker := f.GetBroker(request.Target.ID)
		if broker == nil || broker.Status != "active" || broker.IncarnationID != request.Target.Incarnation ||
			(request.Readmission && !broker.PartitionLocalReadmission) {
			return partitioncommit.ErrFenced
		}
		if request.LocalCommit && !meta.LocalCommit {
			return partitioncommit.ErrAuthorityPending
		}
		if meta.LocalCommit != request.LocalCommit {
			return partitioncommit.ErrFenced
		}
		if !meta.LocalCommit && meta.CommittedHWM < request.Evidence.Boundary.End {
			return partitioncommit.ErrAuthorityPending
		}
		return nil
	}
	if err := check(); err != nil {
		return empty, err
	}
	start := p.GetFirstOffset()
	if request.LocalCommit {
		if request.Evidence.Boundary.Start < start {
			return empty, &partitioncommit.RetiredPrefixError{FirstOffset: start}
		}
		start = request.Evidence.Boundary.Start
	}
	var cut partitioncommit.Boundary
	var content disk.ContentGeneration
	var err error
	if request.Readmission || request.RequireExact {
		// Recovery and admission certify synced data even when regular ACKs
		// are allowed to use buffered writes.
		cut, content, err = partitioncommit.ReadBoundary(ctx, partitionRetainedLog{p}, start, request.Evidence.Boundary.End)
	} else {
		cut, content, err = partitioncommit.ReadAppendedBoundary(ctx, p, start, request.Evidence.Boundary.End)
	}
	if err != nil {
		return empty, err
	}
	// Equal offsets do not certify equal data. Until peers can exchange
	// a digest for the shared retained range, a different anchor cannot vote.
	if cut != request.Evidence.Boundary {
		return empty, partitioncommit.ErrConflict
	}
	if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
		return empty, err
	}
	if err := check(); err != nil {
		return empty, err
	}
	evidence := partitioncommit.Evidence{Generation: request.Evidence.Generation, Boundary: cut}
	if err := f.partitionCommitStore.InstallCommitted(request.Partition, evidence); err != nil {
		// A retried receipt can arrive after the same authority advanced.
		current, readErr := f.partitionCommitStore.Read(request.Partition)
		if request.RequireExact || !errors.Is(err, partitioncommit.ErrRegression) || readErr != nil ||
			current.Generation != evidence.Generation || current.Boundary.End <= evidence.Boundary.End {
			return empty, err
		}
	}
	if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
		return empty, err
	}
	if err := check(); err != nil {
		return empty, err
	}
	return evidence, nil
}

// StageReplicaCatchupCommitEvidence runs inside the receiver recovery fence.
// The returning replica saves the verified and synced cut before advancing its
// checkpoint. It still cannot vote until the leader verifies and admits it.
func (f *BrokerFSM) StageReplicaCatchupCommitEvidence(ctx context.Context, request ReplicaCatchupRequest, batch ReplicaCatchupBatch) error {
	authority := request.localAuthority
	if f.partitionCommitStore == nil || !request.LocalCommit || authority == nil || !authority.meta.LocalCommit ||
		batch.Topic != request.Topic || batch.Partition != request.Partition || batch.BrokerID != f.partitionCommitBroker ||
		batch.SourceBroker != request.Leader || !batch.Verified || batch.TruncateTo != nil ||
		batch.CommittedHWM < authority.meta.CommittedHWM || authority.partition.NextOffset() != batch.CommittedHWM ||
		authority.definition.InstanceID == "" {
		return partitioncommit.ErrFenced
	}
	if err := f.validateReplicaRequestAuthority(request); err != nil {
		return err
	}
	p := authority.partition
	key := partitioncommit.Partition{TopicInstanceID: authority.definition.InstanceID, ID: request.Partition}
	generation := PartitionCommitGeneration(&authority.meta)
	start := p.GetFirstOffset()
	saved, err := f.partitionCommitStore.Read(key)
	if err != nil && !errors.Is(err, partitioncommit.ErrUnknown) {
		return err
	}
	if err == nil && saved.Generation.LifecycleEpoch == generation.LifecycleEpoch {
		start = max(start, saved.Boundary.Start)
	}
	boundary, content, err := partitioncommit.ReadBoundary(ctx, partitionRetainedLog{p}, start, batch.CommittedHWM)
	if err != nil {
		return err
	}
	if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
		return err
	}
	return f.partitionCommitStore.InstallCommitted(key, partitioncommit.Evidence{Generation: generation, Boundary: boundary})
}

// CheckCommitRecovery fences a recovery operation to both registered process
// incarnations and the partition's current authority.
func (f *BrokerFSM) CheckCommitRecovery(request partitioncommit.WitnessRequest) error {
	key := fmt.Sprintf("%s-%d", request.Topic, request.Partition.ID)
	f.mu.RLock()
	defer f.mu.RUnlock()
	meta, def := f.partitionMetadata[key], f.topicState[request.Topic]
	leader, target := f.brokers[request.Leader], f.brokers[request.Target.ID]
	if meta != nil && def != nil && def.InstanceID == request.Partition.TopicInstanceID {
		current := PartitionCommitGeneration(meta)
		if current.LifecycleEpoch < request.Evidence.Generation.LifecycleEpoch ||
			current.LeaderEpoch < request.Evidence.Generation.LeaderEpoch ||
			current.ISRRevision < request.Evidence.Generation.ISRRevision {
			return partitioncommit.ErrAuthorityPending
		}
	}
	if f.partitionCommitStore == nil || !request.LocalCommit || request.Readmission || request.Recovery == nil || meta == nil || def == nil ||
		!meta.LocalCommit || !meta.CommittedHWMKnown || def.InstanceID != request.Partition.TopicInstanceID ||
		meta.Leader != request.Leader || PartitionCommitGeneration(meta) != request.Evidence.Generation ||
		leader == nil || target == nil || leader.Status != "active" || target.Status != "active" ||
		!leader.PartitionLocalCommit || !target.PartitionLocalCommit ||
		request.SourceIncarnation == "" || leader.IncarnationID != request.SourceIncarnation ||
		request.Target.Incarnation == "" || target.IncarnationID != request.Target.Incarnation ||
		!containsString(meta.Replicas, request.Leader) || !containsString(meta.Replicas, request.Target.ID) ||
		!containsString(meta.ISR, request.Leader) || !containsString(meta.ISR, request.Target.ID) {
		return partitioncommit.ErrFenced
	}
	return nil
}

// WithCommitRecoveryAppend prevents an old recovery page from changing a
// partition after a Raft transition or local replacement.
func (f *BrokerFSM) WithCommitRecoveryAppend(ctx context.Context, request partitioncommit.WitnessRequest, p *topic.Partition, appendPage func() error) error {
	unlock, err := lockSourceContext(ctx, &f.transitionMu, &f.materializationMu)
	if err != nil {
		return err
	}
	defer unlock()
	if err := f.CheckCommitRecovery(request); err != nil {
		return err
	}
	current, err := f.replicaRecoveryPartition(request.Topic, request.Partition.ID)
	if err != nil || current != p {
		return partitioncommit.ErrFenced
	}
	return appendPage()
}

// FenceCommitRecovery returns the saved cut only after fencing any older
// witness writer. Its compare-and-set preserves concurrent higher evidence.
func (f *BrokerFSM) FenceCommitRecovery(request partitioncommit.WitnessRequest) (partitioncommit.Evidence, error) {
	if err := f.CheckCommitRecovery(request); err != nil {
		return partitioncommit.Evidence{}, err
	}
	saved, err := f.partitionCommitStore.Read(request.Partition)
	if err != nil {
		return partitioncommit.Evidence{}, err
	}
	if saved.Generation != request.Evidence.Generation {
		if err := f.partitionCommitStore.Fence(request.Partition, saved, request.Evidence.Generation); err != nil {
			return partitioncommit.Evidence{}, err
		}
		saved.Generation = request.Evidence.Generation
	}
	if err := f.CheckCommitRecovery(request); err != nil {
		return partitioncommit.Evidence{}, err
	}
	return saved, nil
}

type partitionRetainedLog struct{ *topic.Partition }

func (p partitionRetainedLog) RetainedPrefixContext(ctx context.Context, start, end uint64) (disk.RetainedPrefixResult, error) {
	return p.SyncCommitPrefixContext(ctx, start, end)
}

// VerifyLocalCommitEvidence checks the retained portion of a stored boundary
// before serving under a new leader epoch. Unbound legacy topics have no
// separately identifiable journal entry and continue to use Raft recovery.
func (f *BrokerFSM) VerifyLocalCommitEvidence(ctx context.Context, name string, p *topic.Partition) (partitioncommit.Evidence, error) {
	var empty partitioncommit.Evidence
	meta, definition := f.GetLeaderElectionState(name, p.ID())
	if meta == nil || !meta.LocalCommit {
		return empty, partitioncommit.ErrFenced
	}
	if f.partitionCommitStore == nil || definition == nil || definition.InstanceID == "" {
		return empty, partitioncommit.ErrUnknown
	}
	key := partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: p.ID()}
	current, err := f.partitionCommitStore.Read(key)
	if err != nil {
		return empty, err
	}
	next := PartitionCommitGeneration(meta)
	if current.Generation.LifecycleEpoch != next.LifecycleEpoch || !meta.CommittedHWMKnown ||
		current.Generation.LeaderEpoch > next.LeaderEpoch || current.Generation.ISRRevision > next.ISRRevision ||
		current.Boundary.End < meta.CommittedHWM || p.NextOffset() < current.Boundary.End {
		return empty, fmt.Errorf("%w: %s-%d saved HWM %d is outside recovery authority or local log", partitioncommit.ErrFenced, name, p.ID(), current.Boundary.End)
	}
	if p.GetFirstOffset() <= current.Boundary.Start {
		cut, content, err := partitioncommit.ReadBoundary(ctx, partitionRetainedLog{p}, current.Boundary.Start, current.Boundary.End)
		if err != nil {
			return empty, err
		}
		if current.Boundary != (partitioncommit.Boundary{}) && cut != current.Boundary {
			return empty, partitioncommit.ErrConflict
		}
		if err := p.CheckReplicaContentGeneration(ctx, content); err != nil {
			return empty, err
		}
	}
	// A locally retired prefix cannot be hashed again. The committed offset
	// checks still apply, and the successor preserves the durable floor.
	latest, latestDefinition := f.GetLeaderElectionState(name, p.ID())
	if latest == nil || latestDefinition == nil || latestDefinition.InstanceID != definition.InstanceID ||
		latest.Leader != meta.Leader || PartitionCommitGeneration(latest) != next {
		return empty, partitioncommit.ErrFenced
	}
	if current.Generation != next {
		if err := f.partitionCommitStore.Fence(key, current, next); err != nil {
			return empty, err
		}
		current.Generation = next
	}
	return current, nil
}
