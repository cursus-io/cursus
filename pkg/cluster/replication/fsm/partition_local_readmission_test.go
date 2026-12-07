package fsm

import (
	"encoding/json"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/topic"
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
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data)))
	require.False(t, meta.LocalCommit)

	definition.Policy.CleanupPolicy = config.CleanupPolicyDelete
	definition.ReplicationFactor = 2
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data)), "temporary replica assignments cannot activate")
	meta.Replicas = []string{"leader", "second"}
	meta.ISR = []string{"leader", "leader"}
	require.Equal(t, ErrPartitionCommitFenced, fsm.applyPartitionLocalCommitActivation(string(data)), "a duplicate ISR entry is not an additional replica")

	definition.ReplicationFactor = 1
	meta.Replicas = []string{"leader"}
	meta.ISR = []string{"leader"}
	require.Nil(t, fsm.applyPartitionLocalCommitActivation(string(data)))
	require.True(t, meta.LocalCommit)
}
