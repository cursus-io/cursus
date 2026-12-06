package fsm

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestBrokerFailureDomainRegistrationAndLegacySnapshot(t *testing.T) {
	f := NewBrokerFSM(nil, nil)
	require.Nil(t, f.applyRegisterCommand(`{"id":"legacy","addr":"legacy:9001","status":"active"}`))
	require.Nil(t, f.applyRegisterCommand(`{"id":"broker","addr":"broker:9001","status":"active","incarnation_id":"current","failure_domain":"region-az.1"}`))
	require.Error(t, f.applyRegisterCommand(`{"id":"broker","addr":"broker:9001","status":"active","failure_domain":"az 2"}`).(error))
	require.Equal(t, "region-az.1", f.GetBroker("broker").FailureDomain)
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	sink := &failureDomainSnapshotSink{}
	require.NoError(t, snapshot.Persist(sink))
	require.NotContains(t, sink.String(), "failure_domain")

	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(strings.NewReader(sink.String()))))
	require.Empty(t, restored.GetBroker("legacy").FailureDomain)
	require.Empty(t, restored.GetBroker("broker").FailureDomain)
	encoded, err := json.Marshal(restored.GetBroker("legacy"))
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "failure_domain")

	stale := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"retired","failure_domain":"wrong-rack"}`)}
	require.NotNil(t, restored.Apply(stale))
	require.Empty(t, restored.GetBroker("broker").FailureDomain)
	report := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"current","failure_domain":"region-az.1"}`)}
	require.Nil(t, f.Apply(report))
	require.Nil(t, restored.Apply(report))
	require.Equal(t, f.GetBroker("broker"), restored.GetBroker("broker"))
	conflict := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"current","failure_domain":"wrong-rack"}`)}
	require.NotNil(t, restored.Apply(conflict))
	require.Equal(t, "region-az.1", restored.GetBroker("broker").FailureDomain)

	require.Nil(t, restored.applyDeregisterCommand(`{"id":"broker","incarnation_id":"current","incarnation_epoch":1}`))
	require.NotNil(t, restored.Apply(report))
	require.Equal(t, "inactive", restored.GetBroker("broker").Status)
}

type failureDomainSnapshotSink struct {
	bytes.Buffer
}

func (*failureDomainSnapshotSink) ID() string    { return "failure-domain" }
func (*failureDomainSnapshotSink) Cancel() error { return nil }
func (*failureDomainSnapshotSink) Close() error  { return nil }

func TestBrokerFailureDomainPlacementAfterActivation(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	register := func(id, domain string, protocol int) interface{} {
		t.Helper()
		data, err := json.Marshal(BrokerInfo{ID: id, Addr: id + ":9001", Status: "active",
			IncarnationID: id, LifecycleProtocol: protocol, RecoveryProtocol: RecoveryProtocolVersionCurrent,
			FailureDomain: domain})
		require.NoError(t, err)
		return state.applyRegisterCommand(string(data))
	}
	for id, domain := range map[string]string{"a1": "az-a", "a2": "az-a", "b": "az-b", "c": "az-c"} {
		require.Nil(t, register(id, domain, FailureDomainPlacementProtocolVersion))
	}
	require.NotNil(t, state.applyFailureDomainPlacementActivation(`{"servers":["a1","unregistered"]}`))
	require.Nil(t, register("old", "", CooperativePartitionGrowthProtocolVersion))
	require.NotNil(t, state.applyFailureDomainPlacementActivation(`{"servers":["a1","a2","b","c","old"]}`))
	require.False(t, state.FailureDomainPlacementEnabled())
	require.Nil(t, register("old", "az-a", FailureDomainPlacementProtocolVersion))
	require.Nil(t, state.applyRegisterCommand(`{"id":"retired","addr":"retired:9001","status":"active"}`))
	require.Nil(t, state.applyDeregisterCommand(`{"id":"retired"}`))
	create := func(name string) string {
		t.Helper()
		data, err := json.Marshal(TopicCommand{LeaderID: "a2", Definition: &topic.Definition{
			Name: name, Partitions: 1, ReplicationFactor: 3,
		}})
		require.NoError(t, err)
		return string(data)
	}
	require.Nil(t, state.applyTopicCommand(create("before")))
	before := state.GetPartitionMetadata("before-0")
	command := FailureDomainPlacementActivation{Servers: []string{"a1", "a2", "b", "c", "old"}}
	for _, id := range command.Servers {
		broker := state.GetBroker(id)
		command.Brokers = append(command.Brokers, FailureDomainBroker{
			ID: id, Domain: broker.FailureDomain, IncarnationID: broker.IncarnationID, IncarnationEpoch: broker.IncarnationEpoch,
		})
	}
	activation, err := json.Marshal(command)
	require.NoError(t, err)
	legacySnapshot, err := state.Snapshot()
	require.NoError(t, err)
	defer legacySnapshot.Release()
	legacySink := &failureDomainSnapshotSink{}
	require.NoError(t, legacySnapshot.Persist(legacySink))
	fromLegacy := NewBrokerFSM(nil, nil)
	require.NoError(t, fromLegacy.Restore(io.NopCloser(strings.NewReader(legacySink.String()))))
	require.Empty(t, fromLegacy.GetBroker("a2").FailureDomain)
	command.Brokers[0].IncarnationEpoch++
	staleActivation, err := json.Marshal(command)
	require.NoError(t, err)
	require.NotNil(t, state.applyFailureDomainPlacementActivation(string(staleActivation)))
	require.NotNil(t, fromLegacy.applyFailureDomainPlacementActivation(string(staleActivation)))
	require.False(t, state.FailureDomainPlacementEnabled())
	require.False(t, fromLegacy.FailureDomainPlacementEnabled())
	require.Nil(t, state.applyFailureDomainPlacementActivation(string(activation)))
	require.Nil(t, fromLegacy.applyFailureDomainPlacementActivation(string(activation)))
	require.True(t, fromLegacy.FailureDomainPlacementEnabled())
	require.True(t, state.FailureDomainPlacementEnabled())
	require.NotNil(t, register("old", "az-a", CooperativePartitionGrowthProtocolVersion))
	require.NotNil(t, register("old", "az-b", FailureDomainPlacementProtocolVersion))
	require.Equal(t, before, state.GetPartitionMetadata("before-0"))

	afterCommand := create("after")
	require.Nil(t, state.applyTopicCommand(afterCommand))
	after := state.GetPartitionMetadata("after-0")
	require.Nil(t, fromLegacy.applyTopicCommand(afterCommand))
	require.Equal(t, after, fromLegacy.GetPartitionMetadata("after-0"))
	require.Equal(t, "a2", after.Leader)
	require.Equal(t, "a2", after.Replicas[0])
	require.ElementsMatch(t, []string{"a2", "b", "c"}, after.Replicas)

	snapshot, err := state.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	sink := &failureDomainSnapshotSink{}
	require.NoError(t, snapshot.Persist(sink))
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(strings.NewReader(sink.String()))))
	require.True(t, restored.FailureDomainPlacementEnabled())
	require.Empty(t, restored.GetBroker("retired").FailureDomain)
	require.Equal(t, "inactive", restored.GetBroker("retired").Status)
	require.Equal(t, "az-a", restored.GetBroker("a2").FailureDomain)
	require.Equal(t, after, restored.GetPartitionMetadata("after-0"))
	nextCommand := create("next")
	require.Nil(t, restored.applyTopicCommand(nextCommand))
	require.Nil(t, state.applyTopicCommand(nextCommand))
	require.Equal(t, state.GetPartitionMetadata("next-0"), restored.GetPartitionMetadata("next-0"))
}

func TestSpreadReplicaDomainsBalancesWhenReplicationExceedsDomainCount(t *testing.T) {
	brokers := map[string]*BrokerInfo{
		"a1": {FailureDomain: "a"}, "a2": {FailureDomain: "a"}, "a3": {FailureDomain: "a"},
		"b1": {FailureDomain: "b"}, "b2": {FailureDomain: "b"}, "c1": {FailureDomain: "c"},
	}
	got, err := spreadReplicaDomains([]string{"a1", "a2", "a3", "b1", "b2", "c1"}, brokers, "b2", 5)
	require.NoError(t, err)
	require.Equal(t, []string{"b2", "a1", "c1", "a2", "b1"}, got)
}

func TestSpreadReplicaDomainsRejectsAnIncompleteCandidateOrder(t *testing.T) {
	brokers := map[string]*BrokerInfo{
		"broker-a": {FailureDomain: "az-a"},
		"broker-b": {FailureDomain: "az-b"},
	}
	order := []string{"broker-a"}
	replicas, err := spreadReplicaDomains(order, brokers, "", 2)
	require.ErrorContains(t, err, "replication factor 2 exceeds available placement candidates 1")
	require.Nil(t, replicas)

	replicas, err = spreadReplicaDomains(order, brokers, "broker-b", 2)
	require.NoError(t, err)
	require.Equal(t, []string{"broker-b", "broker-a"}, replicas)
}
