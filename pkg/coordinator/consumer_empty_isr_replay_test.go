package coordinator

import (
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestEmptyISRCheckpointActivity(t *testing.T) {
	early, late := time.Unix(10, 0).UTC(), time.Unix(20, 0).UTC()
	proof := func(activity time.Time, cut, offset uint64, rebalance time.Time, suffix bool) string {
		t.Helper()
		c := newAuthorityTestCoordinator(t)
		seed := map[string]*GroupStateSnapshot{"workers": {
			TopicName: "events", RegistrationEpoch: 1, Partitions: []int{0},
			Offsets:         map[string]map[int]uint64{"events": {0: offset}},
			OffsetRevisions: map[string]uint64{"events": 2},
			LastActivity:    activity, LastRebalance: rebalance,
		}}
		env := &ConsumerRecoveryEnvelope{
			Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true, RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
			RaftCompatibilityState: seed, SourcePartitions: map[string][]int{"workers": {0}},
			ReplayStartOffsets: []uint64{cut, 0, 0, 0},
		}
		require.NoError(t, c.ImportStateWithRecovery(seed, env))
		work, err := c.CaptureEmptyISRReplayWork()
		require.NoError(t, err)
		r := strictReader(c)
		r.end = map[int]uint64{0: 5}
		if suffix {
			r.messages[0] = []types.Message{encodedMetadataMessage(t, replayOffset("workers", 1, 3, 43), 4)}
		}
		digest, err := work.EmptyISRReplayDigest(r)
		require.NoError(t, err)
		require.Equal(t, activity, c.ExportState()["workers"].LastActivity)
		require.Equal(t, activity, work.proof.raftCompatibility.ExportState()["workers"].LastActivity)
		prepared, err := work.proof.PrepareFullConsumerMetadataReplay(r)
		require.NoError(t, err)
		require.Equal(t, activity, prepared.scratch.ExportState()["workers"].LastActivity)
		return digest
	}
	zero := time.Time{}
	base := proof(early, 2, 40, zero, false)
	require.Equal(t, base, proof(late, 3, 40, zero, false), "checkpoint-only heartbeat time is local")
	require.NotEqual(t, base, proof(early, 2, 41, zero, false), "offset divergence")
	require.NotEqual(t, base, proof(early, 2, 40, early, false), "rebalance divergence")
	require.NotEqual(t, proof(early, 2, 40, zero, true), proof(late, 2, 40, zero, true), "post-checkpoint sources stay strict")
}

func TestEmptyISRActivityWithoutCheckpoint(t *testing.T) {
	proof := func(activity time.Time) string {
		t.Helper()
		c := newAuthorityTestCoordinator(t)
		seed := map[string]*GroupStateSnapshot{"workers": {
			TopicName: "events", RegistrationEpoch: 1, Partitions: []int{0}, LastActivity: activity,
		}}
		env := &ConsumerRecoveryEnvelope{
			Version: ConsumerRecoveryEnvelopeVersion, KnownComplete: true,
			RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
			RaftCompatibilityState: seed, SourcePartitions: map[string][]int{},
		}
		require.NoError(t, c.ImportStateWithRecovery(seed, env))
		work, err := c.CaptureEmptyISRReplayWork()
		require.NoError(t, err)
		digest, err := work.EmptyISRReplayDigest(strictReader(c))
		require.NoError(t, err)
		return digest
	}
	require.NotEqual(t, proof(time.Unix(10, 0).UTC()), proof(time.Unix(20, 0).UTC()))
}

func TestEmptyISRCheckpointRequiresActivity(t *testing.T) {
	env := &ConsumerRecoveryEnvelope{
		Version: ConsumerRecoveryCheckpointVersion, KnownComplete: true,
		RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
		RaftCompatibilityState: map[string]*GroupStateSnapshot{"workers": {
			TopicName: "events", RegistrationEpoch: 1, Partitions: []int{0},
		}},
		SourcePartitions: map[string][]int{}, ReplayStartOffsets: []uint64{2, 0, 0, 0},
	}
	require.ErrorContains(t, ValidateConsumerRecoveryEnvelope(env), "missing last activity")
}
