package coordinator

import (
	"encoding/json"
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

func TestConsumerCheckpointKeepsLifecycleOnlySuffix(t *testing.T) {
	c := newAuthorityTestCoordinator(t)
	baseline := map[string]*GroupStateSnapshot{"workers": {
		TopicName: "events", RegistrationEpoch: 1, Generation: 1, Partitions: []int{0},
		Offsets: map[string]map[int]uint64{"events": {0: 40}}, OffsetRevisions: map[string]uint64{"events": 2},
		LastActivity: time.Unix(1, 0).UTC(),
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
	lifecycle := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersionLifecycle, Type: ConsumerMetadataRecordLifecycleSnapshot,
		Group: "workers", Epoch: 1, Revision: 2,
		Lifecycle: &GroupLifecycleSnapshot{
			TopicName: "events", Generation: 2, Partitions: []int{0},
			Members: []GroupLifecycleMember{{ID: "joined", Assignments: []int{0}}},
		},
	}
	r.messages[0] = []types.Message{encodedMetadataMessage(t, lifecycle, 3)}
	prepared, err := c.PrepareFullConsumerMetadataReplay(r)
	require.NoError(t, err)
	recovered := prepared.scratch.ExportState()["workers"]
	require.Equal(t, 2, recovered.Generation)
	require.Contains(t, recovered.Members, "joined")
	require.Equal(t, uint64(40), recovered.Offsets["events"][0])
}

func TestPrepareLegacyRecoveryCheckpointMaterializesCommittedReplay(t *testing.T) {
	for _, scenario := range []string{"matching", "advanced", "conflict"} {
		t.Run(scenario, func(t *testing.T) {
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
			switch scenario {
			case "advanced":
				r.messages[0][2] = encodedMetadataMessage(t, replayOffset("workers", 1, 3, 41), 2)
			case "conflict":
				r.messages[0][2] = encodedMetadataMessage(t, replayOffset("workers", 1, 2, 41), 2)
			}
			checkpoint, err := c.PrepareLegacyRecoveryCheckpoint(r)
			if scenario == "conflict" {
				require.Error(t, err)
				require.Nil(t, checkpoint)
				require.Equal(t, uint64(40), c.ExportState()["workers"].Offsets["events"][0])
				return
			}
			require.NoError(t, err)
			require.Equal(t, []uint64{3, 0, 0, 0}, checkpoint.ReplayStartOffsets)
			want := uint64(40)
			if scenario == "advanced" {
				want = 41
			}
			require.Equal(t, want, checkpoint.RaftCompatibilityState["workers"].Offsets["events"][0])
			require.Equal(t, uint64(40), c.ExportState()["workers"].Offsets["events"][0], "preparation must not change the source snapshot")
			restored := newAuthorityTestCoordinator(t)
			require.NoError(t, restored.ImportStateWithRecovery(checkpoint.RaftCompatibilityState, checkpoint))
			acquireReplay(t, restored)
			after, err := restored.PrepareFullConsumerMetadataReplay(r)
			require.NoError(t, err)
			require.Equal(t, want, after.scratch.ExportState()["workers"].Offsets["events"][0])
			require.ErrorIs(t, c.ValidateConsumerMetadataBootstrapEligibility(0), ErrConsumerMetadataBootstrapUnknown,
				"preparation must not install checkpoint authority")
		})
	}
}

func TestPrepareLegacyRecoveryCheckpointReconcilesRaftRegistration(t *testing.T) {
	seed := newAuthorityTestCoordinator(t)
	require.NoError(t, seed.ImportStateWithRecovery(nil, nil))
	acquireReplay(t, seed)
	r := &certifiedLegacyReader{strictReplayReader: strictReader(seed), validate: func() error { return nil }}
	r.messages[0] = []types.Message{
		encodedMetadataMessage(t, replayOffset("workers", 1, 1, 10), 0),
		encodedMetadataMessage(t, replayOffset("workers", 1, 2, 40), 1),
	}
	prepared, err := seed.PrepareFencedLegacyConsumerMetadataReplay(r)
	require.NoError(t, err)
	snapshot := prepared.scratch.ExportState()
	require.True(t, snapshot["workers"].RegistrationInferred)
	snapshot["workers"].RegistrationInferred = false
	snapshot["workers"].LastActivity = time.Unix(1, 0).UTC()

	c := newAuthorityTestCoordinator(t)
	require.NoError(t, c.ImportStateWithRecovery(snapshot, nil))
	acquireReplay(t, c)
	checkpoint, err := c.PrepareLegacyRecoveryCheckpoint(r)
	require.NoError(t, err)
	require.False(t, checkpoint.RaftCompatibilityState["workers"].RegistrationInferred)
	require.Equal(t, uint64(40), checkpoint.RaftCompatibilityState["workers"].Offsets["events"][0])

	r.messages[0] = append(r.messages[0], encodedMetadataMessage(t, replayOffset("workers", 1, 3, 41), 2))
	checkpoint, err = c.PrepareLegacyRecoveryCheckpoint(r)
	require.NoError(t, err)
	require.False(t, checkpoint.RaftCompatibilityState["workers"].RegistrationInferred)
	require.Equal(t, uint64(41), checkpoint.RaftCompatibilityState["workers"].Offsets["events"][0])
	require.Equal(t, uint64(40), c.ExportState()["workers"].Offsets["events"][0])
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
	legacy, err := json.Marshal(OffsetCommitMessage{Group: "g", Topic: "events", Partition: 0, Offset: 10})
	require.NoError(t, err)
	reader.messages[0][10] = types.Message{Offset: 10, Key: "legacy-g-events", Payload: string(legacy)}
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
	require.NotEmpty(t, plan.Removals())
	legacyRemoval, err := types.NewConsumerHistoryRemoval(reader.messages[0][10])
	require.NoError(t, err)
	require.Contains(t, plan.Removals(), legacyRemoval, "certified pre-cut legacy offsets must be removable")
	require.Less(t, plan.Removals()[0].Offset, uint64(51), "checkpoint must make the pre-cut history removable")
	applyHistoryPlanToFixture(reader, plan)
	acquireReplay(t, restored)
	recovered, err := restored.PrepareFullConsumerMetadataReplay(reader)
	require.NoError(t, err)
	require.Equal(t, uint64(100), recovered.scratch.groups["g"].Offsets["events"][0])
}
