package fsm

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestPartitionLocalReadmissionCancellationFencesDelayedMembership(t *testing.T) {
	fsm := NewBrokerFSM(nil, nil)
	fsm.topicState["orders"] = &topic.Definition{Name: "orders", InstanceID: "orders-instance"}
	meta := &PartitionMetadata{
		Leader: "leader", LeaderEpoch: 3, LifecycleEpoch: 1, ISRRevision: 8,
		Replicas: []string{"leader", "returning"}, ISR: []string{"leader"},
		LocalCommit: true, CommittedHWMKnown: true, CommittedHWM: 2,
	}
	fsm.partitionMetadata["orders-0"] = meta
	fsm.brokers["leader"] = &BrokerInfo{ID: "leader", IncarnationID: "source-1", Status: "active", PartitionLocalReadmission: true}
	fsm.brokers["returning"] = &BrokerInfo{ID: "returning", IncarnationID: "target-2", Status: "active", PartitionLocalReadmission: true}

	cmd := PartitionLocalReadmission{
		Topic: "orders", InstanceID: "orders-instance", Generation: PartitionCommitGeneration(meta), HWM: 10,
		Source: partitioncommit.Replica{ID: "leader", Incarnation: "source-1"},
		Target: partitioncommit.Replica{ID: "returning", Incarnation: "target-2"},
	}
	apply := func(cmd PartitionLocalReadmission) interface{} {
		t.Helper()
		data, err := json.Marshal(cmd)
		require.NoError(t, err)
		return fsm.applyPartitionLocalReadmission(string(data))
	}

	cancelled := cmd
	cancelled.Cancel = true
	require.Nil(t, apply(cancelled))
	require.Equal(t, ErrPartitionCommitFenced, apply(cmd), "a late apply cannot change membership")
	require.Equal(t, []string{"leader"}, meta.ISR)
	require.Equal(t, uint64(9), meta.ISRRevision)

	cmd.Generation = PartitionCommitGeneration(meta)
	fsm.brokers["leader"].IncarnationID = "source-2"
	require.Equal(t, ErrPartitionCommitFenced, apply(cmd), "a restarted source invalidates the prior command")
	cmd.Source.Incarnation = "source-2"
	fsm.brokers["returning"].IncarnationID = "target-3"
	require.Equal(t, ErrPartitionCommitFenced, apply(cmd), "the prepared disk receipt only covers the registered target process")
	cmd.Target.Incarnation = "target-3"
	require.Nil(t, apply(cmd))
	require.Equal(t, []string{"leader", "returning"}, meta.ISR)
	require.Equal(t, uint64(10), meta.ISRRevision)
	require.Equal(t, uint64(2), meta.CommittedHWM, "membership does not change the Raft HWM")
}

func TestPartitionLocalCommitActivationReplaysAcrossLegacySnapshots(t *testing.T) {
	const name = "orders"
	definition := topic.DefaultDefinition(name, nil)
	definition.Partitions = 1
	definition.ReplicationFactor = 2
	definition.InstanceID = "891405ce-f7a4-47c2-8bfd-255e764c83a3"
	isr := []string{"leader", "follower"}
	source := NewBrokerFSM(nil, nil)
	source.topicState[name] = &definition
	meta := &PartitionMetadata{Leader: "leader", LeaderEpoch: 1, LifecycleEpoch: definition.LifecycleEpoch,
		PartitionCount: 1, Replicas: isr, ISR: []string{"leader"}, CommittedHWMKnown: true}
	source.partitionMetadata["orders-0"] = meta
	members := []string{"leader", "follower", "observer"}
	for _, id := range members {
		source.brokers[id] = &BrokerInfo{ID: id, Status: "active", IncarnationID: id + "-1", IncarnationEpoch: 1,
			PartitionCommitEvidence: true, PartitionLocalCommit: true, PartitionLocalReadmission: true}
	}
	source.brokers["removed"] = &BrokerInfo{ID: "removed", Status: "inactive"}
	attestation, err := source.PartitionCommitActivationMembers(members)
	require.NoError(t, err)
	_, err = source.PartitionCommitActivationMembers(append(append([]string(nil), members...), "removed"))
	require.Error(t, err, "an offline member still in Raft must block activation")

	snapshot := func(state *BrokerFSM) []byte {
		t.Helper()
		snap, err := state.Snapshot()
		require.NoError(t, err)
		var data bytes.Buffer
		require.NoError(t, snap.Persist(&MockSnapshotSink{Writer: &data}))
		return data.Bytes()
	}
	store, err := partitioncommit.Open(filepath.Join(t.TempDir(), "witness.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	restore := func(data []byte) *BrokerFSM {
		t.Helper()
		state := NewBrokerFSM(nil, nil)
		state.SetPartitionCommitStore("observer", store)
		require.NoError(t, state.Restore(io.NopCloser(bytes.NewReader(data))))
		return state
	}
	older := snapshot(source)
	require.NotContains(t, string(older), "partition_local_commit")
	require.NotContains(t, string(older), "partition_commit_evidence")
	require.True(t, source.GetBroker("leader").PartitionLocalCommit, "snapshot does not revoke live readiness")
	replay := restore(older)
	meta.ISR = isr
	row, err := json.Marshal(meta)
	require.NoError(t, err)
	require.Nil(t, replay.Apply(&raft.Log{Index: 5, Data: append([]byte("PARTITION:orders-0:"), row...)}))
	later := restore(snapshot(source))
	require.NotEqual(t, replay.GetPartitionMetadata("orders-0").ISRRevision, later.GetPartitionMetadata("orders-0").ISRRevision)
	cmd := PartitionLocalCommitActivation{Topic: name, Leader: "leader", InstanceID: definition.InstanceID,
		Generation: PartitionCommitGeneration(replay.GetPartitionMetadata("orders-0")), Members: attestation,
		ISR: []partitioncommit.Replica{{ID: "leader", Incarnation: "leader-1"}, {ID: "follower", Incarnation: "follower-1"}}}
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	for _, state := range []*BrokerFSM{replay, later} {
		require.Nil(t, state.Apply(&raft.Log{Index: 6, Data: append([]byte("PARTITION_LOCAL_COMMIT_ACTIVATE:"), data...)}))
		m, _ := state.GetLeaderElectionState(name, 0)
		require.True(t, m.LocalCommit)
		require.EqualValues(t, 6, m.ISRRevision)
		serial := snapshot(state)
		var header struct{ Version int }
		require.NoError(t, json.Unmarshal(serial, &header))
		require.Equal(t, SnapshotVersionPartitionLocalCommits, header.Version)
		reopened := restore(serial)
		m, _ = reopened.GetLeaderElectionState(name, 0)
		require.EqualValues(t, 6, m.ISRRevision)
		require.True(t, reopened.GetBroker("leader").PartitionLocalCommit)
	}
}

func TestPartitionLocalCommitRecoveryFencesOldEpochAndProcess(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	store, err := partitioncommit.Open(filepath.Join(t.TempDir(), "witness.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	state.SetPartitionCommitStore("follower", store)
	state.topicState["orders"] = &topic.Definition{Name: "orders", InstanceID: "orders-instance"}
	meta := &PartitionMetadata{Leader: "leader", LeaderEpoch: 3, LifecycleEpoch: 1, ISRRevision: 9,
		Replicas: []string{"leader", "follower"}, ISR: []string{"leader", "follower"}, CommittedHWMKnown: true, LocalCommit: true}
	state.partitionMetadata["orders-0"] = meta
	for _, id := range meta.ISR {
		state.brokers[id] = &BrokerInfo{ID: id, Status: "active", IncarnationID: id + "-2", PartitionLocalCommit: true}
	}
	generation := PartitionCommitGeneration(meta)
	key := partitioncommit.Partition{TopicInstanceID: "orders-instance", ID: 0}
	old := partitioncommit.Evidence{Generation: generation}
	old.Generation.ISRRevision--
	require.NoError(t, store.Initialize(key, old))
	valid := partitioncommit.WitnessRequest{Topic: "orders", Partition: key, Leader: "leader", SourceIncarnation: "leader-2",
		LocalCommit: true, Target: partitioncommit.Replica{ID: "follower", Incarnation: "follower-2"},
		Evidence: partitioncommit.Evidence{Generation: generation}, Recovery: &partitioncommit.RecoveryExchange{Operation: partitioncommit.RecoveryProbe}}
	stale := valid
	stale.SourceIncarnation = "leader-1"
	_, err = state.FenceCommitRecovery(stale)
	require.ErrorIs(t, err, partitioncommit.ErrFenced)
	stale = valid
	stale.Target.Incarnation = "follower-1"
	_, err = state.FenceCommitRecovery(stale)
	require.ErrorIs(t, err, partitioncommit.ErrFenced)
	fenced, err := state.FenceCommitRecovery(valid)
	require.NoError(t, err)
	require.Equal(t, generation, fenced.Generation)
	require.ErrorIs(t, store.InstallCommitted(key, old), partitioncommit.ErrFenced)
}

func TestPartitionLocalCatchupPreservesCertifiedStart(t *testing.T) {
	const name, leader, receiver = "orders", "node-1", "node-2"
	state, p := indexedRecoveryFSM(t, []types.Message{
		{Offset: 0, Payload: "expired"},
		{Offset: 1, Payload: "retained"},
		{Offset: 2, Payload: "catch-up"},
	})
	meta := state.partitionMetadata[name+"-0"]
	meta.LocalCommit, meta.ISRRevision, meta.CommittedHWM = true, 9, 2
	for _, id := range []string{leader, receiver} {
		state.brokers[id].RecoveryProtocol = BootstrapRecoveryProtocolVersion
		state.brokers[id].PartitionLocalReadmission = true
	}
	definition := state.tm.GetTopic(name).Definition()
	definition.InstanceID = "891405ce-f7a4-47c2-8bfd-255e764c83a3"
	require.NoError(t, state.tm.ApplyDefinition(definition))
	state.topicState[name] = &definition
	authority, ok := state.replicaRequestState(receiver, name, 0)
	require.True(t, ok)
	require.NotEmpty(t, authority.definition.InstanceID)
	require.Zero(t, p.GetFirstOffset())

	store, err := partitioncommit.Open(filepath.Join(t.TempDir(), "witness.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	state.SetPartitionCommitStore(receiver, store)
	generation := PartitionCommitGeneration(meta)
	key := partitioncommit.Partition{TopicInstanceID: authority.definition.InstanceID, ID: 0}
	saved, _, err := partitioncommit.ReadBoundary(t.Context(), partitionRetainedLog{p}, 1, 2)
	require.NoError(t, err)
	require.NoError(t, store.InstallCommitted(key, partitioncommit.Evidence{Generation: generation, Boundary: saved}))

	request := ReplicaCatchupRequest{
		Topic: name, Partition: 0, Leader: leader, BrokerID: receiver,
		LocalCommit: true, ISRRevision: meta.ISRRevision, localAuthority: &authority,
	}
	batch := ReplicaCatchupBatch{Topic: name, Partition: 0, SourceBroker: leader, BrokerID: receiver, Verified: true, CommittedHWM: 3}
	require.NoError(t, state.StageReplicaCatchupCommitEvidence(t.Context(), request, batch))

	evidence, err := state.ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	expected, _, err := partitioncommit.ReadBoundary(t.Context(), partitionRetainedLog{p}, 1, 3)
	require.NoError(t, err)
	require.Equal(t, partitioncommit.Evidence{Generation: generation, Boundary: expected}, evidence)
}

func TestPartitionLocalCommitActivationKeepsCompactedTopicOnRaft(t *testing.T) {
	fsm := NewBrokerFSM(nil, nil)
	definition := topic.DefaultDefinition("orders", nil)
	definition.InstanceID = "orders-instance"
	definition.ReplicationFactor = 1
	definition.Policy.CleanupPolicy = config.CleanupPolicyCompact
	fsm.topicState["orders"] = &definition
	meta := &PartitionMetadata{
		Leader: "leader", LeaderEpoch: 3, LifecycleEpoch: 1, ISRRevision: 1,
		Replicas: []string{"leader"}, ISR: []string{"leader"}, CommittedHWMKnown: true,
	}
	fsm.partitionMetadata["orders-0"] = meta
	fsm.brokers["leader"] = &BrokerInfo{ID: "leader", PartitionLocalCommit: true, PartitionLocalReadmission: true}
	cmd := PartitionLocalCommitActivation{
		Topic: "orders", InstanceID: definition.InstanceID, Leader: "leader", Generation: PartitionCommitGeneration(meta),
	}
	data, err := json.Marshal(cmd)
	require.NoError(t, err)
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data), 0))
	require.False(t, meta.LocalCommit)

	definition.Policy.CleanupPolicy = config.CleanupPolicyDelete
	definition.ReplicationFactor = 2
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data), 0), "temporary replica assignments cannot activate")
	meta.Replicas = []string{"leader", "second"}
	meta.ISR = []string{"leader", "leader"}
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data), 0), "a duplicate ISR entry is not an additional replica")

	definition.ReplicationFactor = 1
	meta.Replicas = []string{"leader"}
	meta.ISR = []string{"leader"}
	require.Nil(t, fsm.applyPartitionLocalCommitActivation(string(data), 0))
	require.True(t, meta.LocalCommit)
}
