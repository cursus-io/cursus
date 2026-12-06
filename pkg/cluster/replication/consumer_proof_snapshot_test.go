package replication

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func consumerProofTestState(index, offset uint64, envelope *coordinator.ConsumerRecoveryEnvelope) fsm.BrokerFSMState {
	return fsm.BrokerFSMState{
		Version: fsm.SnapshotVersionCurrent, Applied: index, ConsumerRecovery: envelope,
		GroupState: map[string]*coordinator.GroupStateSnapshot{
			"workers": {TopicName: "events", RegistrationEpoch: 1, Offsets: map[string]map[int]uint64{"events": {0: offset}}},
		},
	}
}

func consumerProofTestEnvelope() *coordinator.ConsumerRecoveryEnvelope {
	return &coordinator.ConsumerRecoveryEnvelope{
		Version: coordinator.ConsumerRecoveryEnvelopeVersion, KnownComplete: true,
		RaftCompatibilityKnown: true, SourcePartitionsKnown: true,
		RaftCompatibilityState: map[string]*coordinator.GroupStateSnapshot{},
		SourcePartitions:       map[string][]int{"workers": {0}},
	}
}

func writeConsumerProofTestSnapshot(t *testing.T, dir string, state fsm.BrokerFSMState) string {
	t.Helper()
	store, err := raft.NewFileSnapshotStore(dir, 2, io.Discard)
	require.NoError(t, err)
	_, transport := raft.NewInmemTransport("broker")
	t.Cleanup(func() { require.NoError(t, transport.Close()) })
	configuration := raft.Configuration{Servers: []raft.Server{{Suffrage: raft.Voter, ID: "broker", Address: "broker"}}}
	sink, err := store.Create(1, state.Applied, 5, configuration, 1, transport)
	require.NoError(t, err)
	require.NoError(t, json.NewEncoder(sink).Encode(state))
	require.NoError(t, sink.Close())
	return filepath.Join(dir, "snapshots", sink.ID())
}

func TestStageConsumerProofSnapshotPreservesRaftState(t *testing.T) {
	dir := t.TempDir()
	complete := consumerProofTestEnvelope()
	partial := &coordinator.ConsumerRecoveryEnvelope{
		Version: complete.Version, SourcePartitionsKnown: true, SourcePartitions: complete.SourcePartitions,
	}
	legacyState := consumerProofTestState(42, 100, partial)
	legacy := writeConsumerProofTestSnapshot(t, filepath.Join(dir, "legacy"), legacyState)
	proof := writeConsumerProofTestSnapshot(t, filepath.Join(dir, "proof"), consumerProofTestState(42, 100, complete))

	stageBase := filepath.Join(dir, "stage")
	require.NoError(t, os.Mkdir(stageBase, 0o700))
	output := filepath.Join(stageBase, "snapshots")
	result, err := StageConsumerProofSnapshot(legacy, proof, output)
	require.NoError(t, err)
	require.Equal(t, StagedConsumerProofSnapshot{Snapshot: filepath.Join(output, filepath.Base(legacy)), Index: 42, Term: 5}, result)

	store, err := raft.NewFileSnapshotStore(stageBase, 2, io.Discard)
	require.NoError(t, err)
	meta, reader, err := store.Open(filepath.Base(legacy))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	require.Equal(t, result.Index, meta.Index)
	require.Equal(t, result.Term, meta.Term)
	var staged fsm.BrokerFSMState
	require.NoError(t, json.NewDecoder(reader).Decode(&staged))
	require.Equal(t, complete, staged.ConsumerRecovery)
	require.Equal(t, legacyState.GroupState, staged.GroupState)
	original, err := readConsumerProofSnapshot(legacy)
	require.NoError(t, err)
	require.Equal(t, partial, original.recovery)

	_, err = StageConsumerProofSnapshot(legacy, proof, output)
	require.ErrorContains(t, err, "create new staging directory")
}

func TestStageConsumerProofSnapshotRejectsIncompatibleEvidence(t *testing.T) {
	complete := consumerProofTestEnvelope()
	for _, tc := range []struct {
		name          string
		legacy, donor fsm.BrokerFSMState
		message       string
	}{
		{"unknown evidence", consumerProofTestState(42, 100, nil), consumerProofTestState(42, 100, nil), "lacks complete"},
		{"complete legacy evidence", consumerProofTestState(42, 100, complete), consumerProofTestState(42, 100, complete), "already has complete"},
		{"different Raft index", consumerProofTestState(42, 100, nil), consumerProofTestState(43, 100, complete), "same Raft cut"},
		{"different committed offset", consumerProofTestState(42, 100, nil), consumerProofTestState(42, 101, complete), "differ outside"},
		{"conflicting known source partitions", consumerProofTestState(42, 100, &coordinator.ConsumerRecoveryEnvelope{
			Version: complete.Version, SourcePartitionsKnown: true, SourcePartitions: map[string][]int{"workers": {1}},
		}), consumerProofTestState(42, 100, complete), "conflicts with known legacy source partitions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			legacy := writeConsumerProofTestSnapshot(t, filepath.Join(dir, "legacy"), tc.legacy)
			donor := writeConsumerProofTestSnapshot(t, filepath.Join(dir, "proof"), tc.donor)
			output := filepath.Join(dir, "stage")
			_, err := StageConsumerProofSnapshot(legacy, donor, output)
			require.ErrorContains(t, err, tc.message)
			require.NoDirExists(t, output)
		})
	}
}

func TestStageConsumerProofSnapshotRejectsCorruptionAndInPlaceOutput(t *testing.T) {
	dir := t.TempDir()
	legacyBase := filepath.Join(dir, "legacy")
	legacy := writeConsumerProofTestSnapshot(t, legacyBase, consumerProofTestState(42, 100, nil))
	proof := writeConsumerProofTestSnapshot(t, filepath.Join(dir, "proof"), consumerProofTestState(42, 100, consumerProofTestEnvelope()))

	inPlace := filepath.Join(legacyBase, "nested")
	_, err := StageConsumerProofSnapshot(legacy, proof, inPlace)
	require.ErrorContains(t, err, "outside both input Raft directories")
	require.NoDirExists(t, inPlace)

	path := filepath.Join(proof, "state.bin")
	state, err := os.ReadFile(path)
	require.NoError(t, err)
	state[0] ^= 1
	require.NoError(t, os.WriteFile(path, state, 0o600))

	output := filepath.Join(dir, "stage")
	_, err = StageConsumerProofSnapshot(legacy, proof, output)
	require.ErrorContains(t, err, "proof snapshot: snapshot size or checksum mismatch")
	require.NoDirExists(t, output)
}
