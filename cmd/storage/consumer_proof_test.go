package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc64"
	"os"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func writeConsumerProofFixture(t *testing.T, base string, index uint64, envelope *coordinator.ConsumerRecoveryEnvelope, offset uint64) string {
	t.Helper()
	const term = 5
	configuration := raft.Configuration{Servers: []raft.Server{
		{Suffrage: raft.Voter, ID: "broker-1", Address: "broker-1"},
		{Suffrage: raft.Voter, ID: "broker-2", Address: "broker-2"},
		{Suffrage: raft.Voter, ID: "broker-3", Address: "broker-3"},
	}}
	state := fsm.BrokerFSMState{
		Version:          fsm.SnapshotVersionCurrent,
		Applied:          index,
		ConsumerRecovery: envelope,
		GroupState: map[string]*coordinator.GroupStateSnapshot{
			"workers": {TopicName: "events", RegistrationEpoch: 1, Offsets: map[string]map[int]uint64{"events": {0: offset}}},
		},
	}
	snapshotID := fmt.Sprintf("%d-%d-1", term, index)
	dir := filepath.Join(base, "snapshots", snapshotID)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	data, err := json.Marshal(state)
	require.NoError(t, err)
	digest := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = digest.Write(data)
	meta, err := json.Marshal(struct {
		raft.SnapshotMeta
		CRC []byte
	}{
		raft.SnapshotMeta{Version: 1, ID: snapshotID, Index: index, Term: term, Configuration: configuration, ConfigurationIndex: 1, Size: int64(len(data))},
		digest.Sum(nil),
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "state.bin"), data, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0o600))
	return dir
}

func fullConsumerProofFixture() *coordinator.ConsumerRecoveryEnvelope {
	return &coordinator.ConsumerRecoveryEnvelope{
		Version:                coordinator.ConsumerRecoveryEnvelopeVersion,
		KnownComplete:          true,
		RaftCompatibilityKnown: true,
		SourcePartitionsKnown:  true,
		RaftCompatibilityState: map[string]*coordinator.GroupStateSnapshot{},
		SourcePartitions:       map[string][]int{"workers": {0}},
	}
}

func TestStageConsumerProofPreservesTheRaftCut(t *testing.T) {
	dir := t.TempDir()
	legacy := writeConsumerProofFixture(t, filepath.Join(dir, "legacy"), 42, nil, 100)
	proof := writeConsumerProofFixture(t, filepath.Join(dir, "proof"), 42, fullConsumerProofFixture(), 100)
	legacyState, err := os.ReadFile(filepath.Join(legacy, "state.bin"))
	require.NoError(t, err)
	legacyMeta, err := os.ReadFile(filepath.Join(legacy, "meta.json"))
	require.NoError(t, err)
	donorState, err := os.ReadFile(filepath.Join(proof, "state.bin"))
	require.NoError(t, err)
	base := filepath.Join(dir, "staging", "snapshots")
	require.NoError(t, os.MkdirAll(filepath.Dir(base), 0o700))

	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{
		"consumer-metadata", "stage-proof", "--legacy-snapshot", legacy,
		"--proof-snapshot", proof, "--output-dir", base,
	}, &stdout, &stderr), stderr.String())
	require.Empty(t, stderr.String())
	var result replication.StagedConsumerProofSnapshot
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &result))
	require.Equal(t, uint64(42), result.Index)
	require.Equal(t, uint64(5), result.Term)
	require.Equal(t, filepath.Base(legacy), filepath.Base(result.Snapshot))

	// HashiCorp Raft must open the staged artifact with the original snapshot
	// identity and verify its updated checksum.
	store, err := raft.NewFileSnapshotStore(filepath.Dir(base), 3, nil)
	require.NoError(t, err)
	meta, reader, err := store.Open(filepath.Base(legacy))
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	var staged fsm.BrokerFSMState
	require.NoError(t, json.NewDecoder(reader).Decode(&staged))
	require.Equal(t, result.Index, meta.Index)
	require.Equal(t, result.Term, meta.Term)
	require.Equal(t, uint64(100), staged.GroupState["workers"].Offsets["events"][0])
	require.Equal(t, fullConsumerProofFixture(), staged.ConsumerRecovery)

	for path, expected := range map[string][]byte{
		filepath.Join(legacy, "state.bin"): legacyState,
		filepath.Join(legacy, "meta.json"): legacyMeta,
		filepath.Join(proof, "state.bin"):  donorState,
	} {
		actual, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
	}
	_, err = replication.StageConsumerProofSnapshot(legacy, proof, base)
	require.ErrorContains(t, err, "create new staging directory")
}

func TestStageConsumerProofRefusesInsufficientEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		index     uint64
		envelope  *coordinator.ConsumerRecoveryEnvelope
		offset    uint64
		errorText string
	}{
		{"unknown evidence", 42, &coordinator.ConsumerRecoveryEnvelope{Version: 1}, 100, "lacks complete"},
		{"different Raft index", 43, fullConsumerProofFixture(), 100, "same Raft cut"},
		{"different committed offset", 42, fullConsumerProofFixture(), 101, "differ outside"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			legacy := writeConsumerProofFixture(t, filepath.Join(dir, "legacy"), 42, nil, 100)
			donor := writeConsumerProofFixture(t, filepath.Join(dir, "proof"), tc.index, tc.envelope, tc.offset)
			output := filepath.Join(dir, "staging")
			_, err := replication.StageConsumerProofSnapshot(legacy, donor, output)
			require.ErrorContains(t, err, tc.errorText)
			require.NoDirExists(t, output)
		})
	}
}

func TestStageConsumerProofRefusesCorruptInputAndInPlaceOutput(t *testing.T) {
	dir := t.TempDir()
	legacyBase := filepath.Join(dir, "legacy")
	legacy := writeConsumerProofFixture(t, legacyBase, 42, nil, 100)
	proof := writeConsumerProofFixture(t, filepath.Join(dir, "proof"), 42, fullConsumerProofFixture(), 100)
	output := filepath.Join(legacyBase, "nested")
	_, err := replication.StageConsumerProofSnapshot(legacy, proof, output)
	require.ErrorContains(t, err, "outside both input Raft directories")
	require.NoDirExists(t, output)

	state := filepath.Join(proof, "state.bin")
	data, err := os.ReadFile(state)
	require.NoError(t, err)
	data[0] ^= 1
	require.NoError(t, os.WriteFile(state, data, 0o600))
	output = filepath.Join(dir, "staging")
	_, err = replication.StageConsumerProofSnapshot(legacy, proof, output)
	require.ErrorContains(t, err, "checksum mismatch")
	require.NoDirExists(t, output)
}

func TestStageConsumerProofPreservesKnownPartialSourceEvidence(t *testing.T) {
	dir := t.TempDir()
	legacy := writeConsumerProofFixture(t, filepath.Join(dir, "legacy"), 42, &coordinator.ConsumerRecoveryEnvelope{
		Version:               coordinator.ConsumerRecoveryEnvelopeVersion,
		SourcePartitionsKnown: true,
		SourcePartitions:      map[string][]int{"workers": {1}},
	}, 100)
	donor := writeConsumerProofFixture(t, filepath.Join(dir, "proof"), 42, fullConsumerProofFixture(), 100)
	output := filepath.Join(dir, "staging")
	_, err := replication.StageConsumerProofSnapshot(legacy, donor, output)
	require.ErrorContains(t, err, "conflicts with known legacy source partitions")
	require.NoDirExists(t, output)
}
