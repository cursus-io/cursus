package coordinator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/transaction"
)

// BuildLegacyRecoveryCheckpoint uses a stopped broker's snapshot and its full
// committed offsets log to derive a checkpoint at the snapshot's HWM vector.
// It never changes the supplied snapshot or grants authority to a live broker.
func BuildLegacyRecoveryCheckpoint(ctx context.Context, groups map[string]*GroupStateSnapshot, recovery *ConsumerRecoveryEnvelope, transactions map[string]*transaction.Snapshot, reader ConsumerMetadataFullCoverageReader) (*ConsumerRecoveryEnvelope, error) {
	if recovery != nil && (recovery.KnownComplete || recovery.RaftCompatibilityKnown || recovery.SourcePartitionsKnown) {
		return nil, fmt.Errorf("consumer recovery already contains authority that an offline checkpoint cannot replace")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	manager := transaction.NewManager()
	if err := manager.ImportState(transactions); err != nil {
		return nil, fmt.Errorf("restore checkpoint transaction decisions: %w", err)
	}
	c := newCompatibilityCoordinator()
	c.offsetTopic = config.ConsumerOffsetsTopicName
	c.offsetTopicPartitionCount = 4
	c.SetTransactionalOffsetResolver(manager)
	if err := c.ImportStateWithRecovery(groups, recovery); err != nil {
		return nil, err
	}
	release, err := c.BeginConsumerMetadataRecovery(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return c.PrepareLegacyRecoveryCheckpoint(reader)
}

// PrepareLegacyRecoveryCheckpoint derives a detached checkpoint from a fully
// covered, committed legacy history. It does not install authority or permit
// compaction: the caller must publish and durably restore the checkpoint at
// the same immutable partition cuts before changing any storage policy.
func (c *Coordinator) PrepareLegacyRecoveryCheckpoint(reader ConsumerMetadataFullCoverageReader) (*ConsumerRecoveryEnvelope, error) {
	if c == nil || reader == nil {
		return nil, fmt.Errorf("consumer recovery checkpoint requires a coordinator and full-coverage reader")
	}
	if err := c.ValidateConsumerMetadataBootstrapEligibility(0); err == nil {
		return nil, fmt.Errorf("consumer recovery authority is already complete")
	} else if !errors.Is(err, ErrConsumerMetadataBootstrapUnknown) {
		return nil, err
	}
	prepared, err := c.PrepareFencedLegacyConsumerMetadataReplay(reader)
	if err != nil {
		return nil, err
	}
	if err := reader.ValidateFullCommittedCoverage(); err != nil {
		return nil, err
	}
	if err := c.validateConsumerMetadataReplayStamp(prepared.stamp); err != nil {
		return nil, err
	}
	baseline := prepared.scratch.ExportState()
	// Legacy snapshots can lag metadata that is already committed through
	// their stored HWM. Startup replays that prefix over the snapshot state;
	// the checkpoint must capture the same materialized result.
	for name, current := range c.ExportState() {
		replayed := baseline[name]
		if replayed != nil && current != nil && !current.RegistrationInferred && replayed.RegistrationInferred && sameCheckpointRegistrationIdentity(replayed, current) {
			// Older Raft registrations can have only versioned OFFSET records on
			// disk. The snapshot proves explicit registration at this identity
			// even when committed offsets or lifecycle state have advanced.
			reconciled := *replayed
			reconciled.RegistrationInferred = false
			baseline[name] = &reconciled
		}
	}
	count, err := reader.ExistingPartitionCount(c.offsetTopic)
	if err != nil {
		return nil, err
	}
	if count <= 0 {
		return nil, fmt.Errorf("consumer recovery checkpoint has no offset partitions")
	}
	checkpoint := &ConsumerRecoveryEnvelope{
		Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true,
		RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
		RaftCompatibilityState: baseline,
		SourcePartitions:       make(map[string][]int),
		ReplayStartOffsets:     make([]uint64, count),
	}
	for p := 0; p < count; p++ {
		first, err := reader.EarliestTopicOffset(c.offsetTopic, p)
		if err != nil {
			return nil, err
		}
		if first != 0 {
			return nil, fmt.Errorf("consumer recovery checkpoint requires history from zero on partition %d", p)
		}
		checkpoint.ReplayStartOffsets[p], err = reader.EndTopicOffset(c.offsetTopic, p)
		if err != nil {
			return nil, err
		}
	}
	for group, sources := range prepared.scratch.metadataSources {
		for partition := range sources {
			checkpoint.SourcePartitions[group] = append(checkpoint.SourcePartitions[group], partition)
		}
	}
	// A mixed legacy snapshot can contain Raft-only groups with no disk record.
	// Conservatively retain every partition as a possible source for them.
	for group := range baseline {
		if len(checkpoint.SourcePartitions[group]) == 0 {
			for p := 0; p < count; p++ {
				checkpoint.SourcePartitions[group] = append(checkpoint.SourcePartitions[group], p)
			}
		}
	}
	for group := range checkpoint.SourcePartitions {
		sort.Ints(checkpoint.SourcePartitions[group])
	}
	if err := ValidateConsumerRecoveryEnvelope(checkpoint); err != nil {
		return nil, err
	}
	if err := c.validateConsumerMetadataReplayStamp(prepared.stamp); err != nil {
		return nil, err
	}
	return checkpoint, nil
}

func sameCheckpointRegistrationIdentity(replayed, snapshot *GroupStateSnapshot) bool {
	return replayed.RegistrationEpoch > 0 && replayed.RegistrationEpoch == snapshot.RegistrationEpoch &&
		!replayed.Deleted && !snapshot.Deleted && replayed.TopicName == snapshot.TopicName &&
		slices.Equal(replayed.Topics, snapshot.Topics) && replayed.TopicPattern == snapshot.TopicPattern &&
		slices.Equal(replayed.TopicPartitions, snapshot.TopicPartitions) &&
		slices.Equal(replayed.Partitions, snapshot.Partitions)
}
