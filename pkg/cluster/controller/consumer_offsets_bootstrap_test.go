package controller

import (
	"encoding/json"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

type bootstrapRaftManager struct {
	*MockRaftManager
	applyCount    int
	configuration raft.Configuration
}

func (m *bootstrapRaftManager) ApplyCommand(prefix string, data []byte) error {
	m.applyCount++
	m.mockFSM.Apply(&raft.Log{Index: uint64(m.applyCount), Data: append([]byte(prefix+":"), data...)})
	return nil
}

func (m *bootstrapRaftManager) GetConfiguration() raft.ConfigurationFuture {
	return staticConfigurationFuture{configuration: m.configuration}
}

func TestBootstrapConsumerOffsetsTopicCommitsOnlyDurableTopology(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	for index, id := range []string{"n1", "n2", "n3"} {
		state.Apply(&raft.Log{Index: uint64(index + 1), Data: []byte(`REGISTER:{"id":"` + id + `","addr":"localhost:7001","status":"active","lifecycle_protocol":2}`)})
	}
	manager := &bootstrapRaftManager{
		MockRaftManager: &MockRaftManager{isLeader: true, mockFSM: state},
		configuration: raft.Configuration{Servers: []raft.Server{
			{ID: "n1", Suffrage: raft.Voter},
			{ID: "n2", Suffrage: raft.Voter},
			{ID: "n3", Suffrage: raft.Voter},
		}},
	}

	require.NoError(t, BootstrapConsumerOffsetsTopic(manager, config.DefaultConfig()))
	metadata := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	require.NotNil(t, metadata)
	require.Contains(t, []string{"n1", "n2", "n3"}, metadata.Leader)
	require.Equal(t, 1, manager.applyCount)

	require.NoError(t, BootstrapConsumerOffsetsTopic(manager, config.DefaultConfig()))
	require.Equal(t, 1, manager.applyCount, "existing durable topology must not be rewritten")
}

func TestBootstrapConsumerOffsetsTopicWaitsForEveryRaftVoter(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"n1","addr":"localhost:7001","status":"active","lifecycle_protocol":2}`)})
	manager := &bootstrapRaftManager{
		MockRaftManager: &MockRaftManager{isLeader: true, mockFSM: state},
		configuration: raft.Configuration{Servers: []raft.Server{
			{ID: "n1", Suffrage: raft.Voter},
			{ID: "n2", Suffrage: raft.Voter},
		}},
	}

	require.Error(t, BootstrapConsumerOffsetsTopic(manager, config.DefaultConfig()))
	require.Equal(t, 0, manager.applyCount)
	require.Nil(t, state.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-0"))
}

func TestBootstrapConsumerOffsetsTopicWaitsForConfiguredReplicationFactor(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"n1","addr":"localhost:7001","status":"active","lifecycle_protocol":2}`)})
	manager := &bootstrapRaftManager{
		MockRaftManager: &MockRaftManager{isLeader: true, mockFSM: state},
		configuration: raft.Configuration{Servers: []raft.Server{
			{ID: "n1", Suffrage: raft.Voter},
		}},
	}

	err := BootstrapConsumerOffsetsTopic(manager, config.DefaultConfig())
	require.ErrorContains(t, err, "waiting for 3 durable active brokers; only 1 registered")
	require.Equal(t, 0, manager.applyCount)
	require.Nil(t, state.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-0"))
}

func TestCooperativeActivationWaitsForLastVoterUpgrade(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	manager := &bootstrapRaftManager{
		MockRaftManager: &MockRaftManager{isLeader: true, mockFSM: state},
		configuration:   raft.Configuration{Servers: []raft.Server{{ID: "a", Suffrage: raft.Voter}, {ID: "b", Suffrage: raft.Voter}}},
	}
	register := func(id string, version int) {
		payload, err := json.Marshal(fsm.BrokerInfo{ID: id, Addr: id + ":7000", Status: "active", IncarnationID: id, LifecycleProtocol: version, RecoveryProtocol: fsm.BootstrapRecoveryProtocolVersion})
		require.NoError(t, err)
		require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("REGISTER:"), payload...)}))
	}
	register("a", fsm.CooperativePartitionGrowthProtocolVersion)
	require.NoError(t, ActivateCooperativeConsumer(manager))
	require.Zero(t, manager.applyCount)
	register("b", fsm.CooperativeConsumerProtocolVersion)
	require.NoError(t, ActivateCooperativeConsumer(manager))
	require.True(t, state.CooperativeConsumerEnabled())
	require.NoError(t, ActivateCooperativeConsumer(manager))
	require.False(t, state.CooperativePartitionGrowthEnabled())
	require.Equal(t, 1, manager.applyCount)
	register("b", fsm.CooperativePartitionGrowthProtocolVersion)
	require.NoError(t, ActivateCooperativeConsumer(manager))
	require.True(t, state.CooperativePartitionGrowthEnabled())
	require.NoError(t, ActivateCooperativeConsumer(manager))
	require.Equal(t, 2, manager.applyCount)
}

func TestFailureDomainPlacementWaitsForAllRaftMembers(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	manager := &bootstrapRaftManager{
		MockRaftManager: &MockRaftManager{isLeader: true, mockFSM: state},
		configuration: raft.Configuration{Servers: []raft.Server{
			{ID: "a", Suffrage: raft.Voter}, {ID: "b", Suffrage: raft.Nonvoter},
		}},
	}
	register := func(id, domain string) {
		t.Helper()
		payload, err := json.Marshal(fsm.BrokerInfo{
			ID: id, Addr: id + ":7000", Status: "active", IncarnationID: id,
			LifecycleProtocol: fsm.FailureDomainPlacementProtocolVersion,
			RecoveryProtocol:  fsm.BootstrapRecoveryProtocolVersion, FailureDomain: domain,
		})
		require.NoError(t, err)
		require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("REGISTER:"), payload...)}))
	}
	register("a", "az-a")
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"retired","addr":"retired:7000","status":"active"}`)}))
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`DEREGISTER:{"id":"retired"}`)}))
	require.NoError(t, ActivateFailureDomainPlacement(manager))
	require.Zero(t, manager.applyCount)
	register("b", "")
	require.NoError(t, ActivateFailureDomainPlacement(manager))
	require.Zero(t, manager.applyCount)
	register("b", "az-b")
	require.NoError(t, ActivateFailureDomainPlacement(manager))
	require.True(t, state.FailureDomainPlacementEnabled())
	require.Equal(t, "az-b", state.GetBroker("b").FailureDomain)
	require.Empty(t, state.GetBroker("retired").FailureDomain)
	require.NoError(t, ActivateFailureDomainPlacement(manager))
	require.Equal(t, 1, manager.applyCount)
}
