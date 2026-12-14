package coordinator

import (
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestConsumerCheckpointReplaysOnlyAfterCommittedCut(t *testing.T) {
	c := newAuthorityTestCoordinator(t)
	checkpoint := &ConsumerRecoveryEnvelope{
		Version:                ConsumerRecoveryCheckpointVersion,
		KnownComplete:          true,
		RaftCompatibilityKnown: true,
		SourcePartitionsKnown:  true,
		RaftCompatibilityState: map[string]*GroupStateSnapshot{"workers": {
			TopicName: "events", RegistrationEpoch: 1, Partitions: []int{0},
			Offsets:         map[string]map[int]uint64{"events": {0: 40}},
			OffsetRevisions: map[string]uint64{"events": 2},
			LastActivity:    time.Unix(1, 0).UTC(),
		}},
		SourcePartitions:   map[string][]int{"workers": {0}},
		ReplayStartOffsets: []uint64{3, 0, 0, 0},
	}
	require.NoError(t, c.ImportStateWithRecovery(checkpoint.RaftCompatibilityState, checkpoint))
	acquireReplay(t, c)
	r := strictReader(c)
	r.messages[0] = []types.Message{
		encodedMetadataMessage(t, replayRegistration("workers", 1), 0),
		encodedMetadataMessage(t, replayOffset("workers", 1, 1, 10), 1),
		encodedMetadataMessage(t, replayOffset("workers", 1, 2, 40), 2),
		encodedMetadataMessage(t, replayOffset("workers", 1, 3, 41), 3),
	}
	prepared, err := c.PrepareFullConsumerMetadataReplay(r)
	require.NoError(t, err)
	require.Equal(t, uint64(41), prepared.scratch.groups["workers"].Offsets["events"][0])
	require.NoError(t, c.ApplyFullConsumerMetadataReplay(prepared))
	_, exported, err := c.ExportStateWithRecovery()
	require.NoError(t, err)
	require.Equal(t, checkpoint.ReplayStartOffsets, exported.ReplayStartOffsets)
	require.Equal(t, ConsumerRecoveryCheckpointVersion, exported.Version)
}

func TestConsumerCheckpointRejectsCutAheadOfCommittedLog(t *testing.T) {
	c := newAuthorityTestCoordinator(t)
	checkpoint := &ConsumerRecoveryEnvelope{
		Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true,
		RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
		RaftCompatibilityState: map[string]*GroupStateSnapshot{},
		SourcePartitions:       map[string][]int{}, ReplayStartOffsets: []uint64{9, 0, 0, 0},
	}
	require.NoError(t, c.ImportStateWithRecovery(nil, checkpoint))
	acquireReplay(t, c)
	_, err := c.PrepareFullConsumerMetadataReplay(strictReader(c))
	require.ErrorContains(t, err, "checkpoint cut")
}

func TestConsumerCheckpointLaterLifecycle(t *testing.T) {
	for _, tombstone := range []bool{false, true} {
		t.Run(map[bool]string{false: "registration", true: "tombstone"}[tombstone], func(t *testing.T) {
			c := newAuthorityTestCoordinator(t)
			baseline := map[string]*GroupStateSnapshot{"workers": {
				TopicName: "events", RegistrationEpoch: 1, Partitions: []int{0},
				Offsets:         map[string]map[int]uint64{"events": {0: 40}},
				OffsetRevisions: map[string]uint64{"events": 2}, LastActivity: time.Unix(1, 0).UTC(),
			}}
			checkpoint := &ConsumerRecoveryEnvelope{
				Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true,
				RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
				RaftCompatibilityState: baseline, SourcePartitions: map[string][]int{"workers": {0}},
				ReplayStartOffsets: []uint64{3, 0, 0, 0},
			}
			require.NoError(t, c.ImportStateWithRecovery(baseline, checkpoint))
			acquireReplay(t, c)
			r := strictReader(c)
			record := replayRegistration("workers", 2)
			if tombstone {
				record.Type = ConsumerMetadataRecordTombstone
				record.Topic = ""
				record.PartitionCount = 0
			}
			r.messages[0] = []types.Message{encodedMetadataMessage(t, record, 3)}
			prepared, err := c.PrepareFullConsumerMetadataReplay(r)
			require.NoError(t, err)
			group := prepared.scratch.ExportState()["workers"]
			if tombstone {
				require.True(t, group.Deleted)
			} else {
				require.Equal(t, uint64(2), group.RegistrationEpoch)
				require.Empty(t, group.Offsets)
			}
		})
	}
}

func TestPrepareLegacyRecoveryCheckpointRequiresMatchingCompleteReplay(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		t.Run(map[bool]string{false: "matching", true: "mismatch"}[mismatch], func(t *testing.T) {
			c := newAuthorityTestCoordinator(t)
			require.NoError(t, c.RegisterGroupFromFSM("events", "workers", 1))
			snapshot := c.ExportState()
			snapshot["workers"].Offsets = map[string]map[int]uint64{"events": {0: 40}}
			snapshot["workers"].OffsetRevisions = map[string]uint64{"events": 2}
			require.NoError(t, c.ImportStateWithRecovery(snapshot, nil))
			acquireReplay(t, c)
			r := &certifiedLegacyReader{strictReplayReader: strictReader(c), validate: func() error { return nil }}
			r.messages[0] = []types.Message{
				encodedMetadataMessage(t, replayRegistration("workers", 1), 0),
				encodedMetadataMessage(t, replayOffset("workers", 1, 1, 10), 1),
				encodedMetadataMessage(t, replayOffset("workers", 1, 2, 40), 2),
			}
			if mismatch {
				r.messages[0][2] = encodedMetadataMessage(t, replayOffset("workers", 1, 3, 41), 2)
			}
			checkpoint, err := c.PrepareLegacyRecoveryCheckpoint(r)
			if mismatch {
				require.Error(t, err)
				require.Nil(t, checkpoint)
			} else {
				require.NoError(t, err)
				require.Equal(t, []uint64{3, 0, 0, 0}, checkpoint.ReplayStartOffsets)
				require.Equal(t, uint64(40), checkpoint.RaftCompatibilityState["workers"].Offsets["events"][0])
			}
			require.ErrorIs(t, c.ValidateConsumerMetadataBootstrapEligibility(0), ErrConsumerMetadataBootstrapUnknown,
				"preparation must not install checkpoint authority")
		})
	}
}

func TestConsumerCheckpointHistoryCompactionRetainsRecovery(t *testing.T) {
	c, reader := newIndexFixture(t, 100)
	all := reader.messages[0]
	reader.messages[0] = all[:51]
	prepared, err := c.PrepareFullConsumerMetadataReplay(reader)
	require.NoError(t, err)
	baseline := prepared.scratch.ExportState()
	baseline["g"].LastActivity = time.Unix(1, 0).UTC()
	baseline["g"].RegistrationInferred = false
	reader.messages[0] = all
	checkpoint := &ConsumerRecoveryEnvelope{
		Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true,
		RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
		RaftCompatibilityState: baseline,
		SourcePartitions:       map[string][]int{"g": {0}},
		ReplayStartOffsets:     []uint64{51, 0, 0, 0},
	}
	restored := newAuthorityTestCoordinator(t)
	require.NoError(t, restored.ImportStateWithRecovery(baseline, checkpoint))
	work, err := restored.TryCaptureConsumerHistoryWork()
	require.NoError(t, err)
	plan, err := work.Prepare(reader, 0, 0, 101)
	require.NoError(t, err)
	require.NotEmpty(t, plan.RemovedRecords())
	require.Less(t, plan.RemovedRecords()[0].Offset, uint64(51), "checkpoint must make the pre-cut history removable")
	applyHistoryPlanToFixture(reader, plan)
	acquireReplay(t, restored)
	recovered, err := restored.PrepareFullConsumerMetadataReplay(reader)
	require.NoError(t, err)
	require.Equal(t, uint64(100), recovered.scratch.groups["g"].Offsets["events"][0])
}
