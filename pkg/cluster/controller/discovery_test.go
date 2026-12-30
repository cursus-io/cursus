package controller

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type MockISRManager struct {
	mock.Mock
}

type LivenessMockISRManager struct {
	MockISRManager
	alive map[string]bool
}

func (m *LivenessMockISRManager) IsBrokerAlive(brokerID string) bool {
	return m.alive[brokerID]
}

type staticConfigurationFuture struct {
	configuration raft.Configuration
}

func (f staticConfigurationFuture) Error() error                      { return nil }
func (f staticConfigurationFuture) Index() uint64                     { return 1 }
func (f staticConfigurationFuture) Configuration() raft.Configuration { return f.configuration }

func (m *MockISRManager) HasQuorum(topic string, partition int, minISR int) bool {
	args := m.Called(topic, partition, minISR)
	return args.Bool(0)
}

func (m *MockISRManager) UpdateHeartbeat(brokerID string) {
	m.Called(brokerID)
}

func (m *MockISRManager) BuildCatchupProofs() []fsm.ISRCatchupProof {
	args := m.Called()
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).([]fsm.ISRCatchupProof)
}

func (m *MockISRManager) SubmitCatchupProofs(nodeID string, proofs []fsm.ISRCatchupProof) error {
	return m.Called(nodeID, proofs).Error(0)
}

func (m *MockISRManager) GetISR(topic string, partition int) []string {
	args := m.Called(topic, partition)
	return args.Get(0).([]string)
}

func (m *MockISRManager) ComputeISR(topic string, partition int) []string {
	args := m.Called(topic, partition)
	return args.Get(0).([]string)
}

func (m *MockISRManager) SetLeader(isLeader bool) {
	m.Called(isLeader)
}

func (m *MockISRManager) Start() {
	m.Called()
}

type ComprehensiveMockRaftManager struct {
	mock.Mock
	isLeader bool
	mockFSM  *fsm.BrokerFSM
}

func (m *ComprehensiveMockRaftManager) IsLeader() bool {
	return m.isLeader
}

func (m *ComprehensiveMockRaftManager) GetLeaderAddress() string {
	args := m.Called()
	return args.String(0)
}

func (m *ComprehensiveMockRaftManager) GetFSM() *fsm.BrokerFSM {
	return m.mockFSM
}

func (m *ComprehensiveMockRaftManager) ApplyCommand(prefix string, data []byte) error {
	args := m.Called(prefix, data)
	if args.Error(0) == nil {
		switch prefix {
		case "REGISTER":
			m.mockFSM.Apply(&raft.Log{Data: append([]byte("REGISTER:"), data...), Index: 1})
		case "DEREGISTER":
			m.mockFSM.Apply(&raft.Log{Data: append([]byte("DEREGISTER:"), data...), Index: 2})
		}
	}
	return args.Error(0)
}

func (m *ComprehensiveMockRaftManager) AddVoter(id string, addr string) error {
	return m.Called(id, addr).Error(0)
}

func (m *ComprehensiveMockRaftManager) AddVoterAtIndex(id string, addr string, index uint64) error {
	return m.Called(id, addr, index).Error(0)
}

func (m *ComprehensiveMockRaftManager) RemoveServer(id string) error {
	return m.Called(id).Error(0)
}

func (m *ComprehensiveMockRaftManager) GetConfiguration() raft.ConfigurationFuture {
	args := m.Called()
	return args.Get(0).(raft.ConfigurationFuture)
}

func (m *ComprehensiveMockRaftManager) GetISRManager() replication.ISRManagerInterface {
	args := m.Called()
	res := args.Get(0)
	if res == nil {
		return nil
	}
	return res.(replication.ISRManagerInterface)
}

func (m *ComprehensiveMockRaftManager) LeaderCh() <-chan bool {
	return nil
}

func (m *ComprehensiveMockRaftManager) ReplicateWithQuorum(topic string, partition int, msg types.Message, minISR int, isIdempotent bool, sequenceScope string) (types.AckResponse, error) {
	return types.AckResponse{}, nil
}

func (m *ComprehensiveMockRaftManager) ReplicateBatchWithQuorum(topic string, partition int, messages []types.Message, minISR int, acks string, isIdempotent bool, sequenceScope string) (types.AckResponse, error) {
	return types.AckResponse{}, nil
}

func (m *ComprehensiveMockRaftManager) ApplyResponse(prefix string, data []byte, timeout time.Duration) (types.AckResponse, error) {
	return types.AckResponse{}, nil
}

func TestServiceDiscovery_RegisterDeregister(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	t.Run("Register Success", func(t *testing.T) {
		rm.On("ApplyCommand", "REGISTER", mock.Anything).Return(nil).Once()
		err := sd.Register()
		assert.NoError(t, err)

		brokers := rm.mockFSM.GetBrokers()
		assert.Len(t, brokers, 1)
		assert.Equal(t, "node1", brokers[0].ID)
		assert.Equal(t, fsm.BrokerProtocolVersionCurrent, brokers[0].LifecycleProtocol)
		rm.AssertExpectations(t)
	})

	t.Run("Deregister Success", func(t *testing.T) {
		rm.On("ApplyCommand", "DEREGISTER", mock.Anything).Return(nil).Once()
		err := sd.Deregister()
		assert.NoError(t, err)

		brokers := rm.mockFSM.GetBrokers()
		assert.Len(t, brokers, 1)
		assert.Equal(t, "inactive", brokers[0].Status)
		rm.AssertExpectations(t)
	})
}

func TestLocalRegistrationWithholdsIncompleteRecoveryCapability(t *testing.T) {
	rm := &ComprehensiveMockRaftManager{mockFSM: fsm.NewBrokerFSMWithTransactionCoordinatorShards(nil, nil, 7)}
	sd := NewServiceDiscoveryImpl(rm, "node-1", "raft:9001", "client:9000")
	var captured fsm.BrokerInfo
	rm.On("ApplyCommand", "REGISTER", mock.Anything).Run(func(args mock.Arguments) {
		require.NoError(t, json.Unmarshal(args.Get(1).([]byte), &captured))
	}).Return(nil).Once()
	require.NoError(t, sd.Register())
	require.Zero(t, captured.RecoveryProtocol, "bootstrap is not complete enough to advertise indexed recovery")
	require.Equal(t, "node-1", captured.ID)
	require.Equal(t, "raft:9001", captured.Addr)
	require.Equal(t, "client:9000", captured.ClientAddr)
	require.Equal(t, sd.BrokerIncarnationID(), captured.IncarnationID)
	require.NotEmpty(t, captured.IncarnationID)
	require.Equal(t, "active", captured.Status)
	require.False(t, captured.LastSeen.IsZero())
	require.Equal(t, 7, captured.TransactionCoordinatorShards)
	require.Equal(t, fsm.BrokerProtocolVersionCurrent, captured.LifecycleProtocol)
	rm.AssertExpectations(t)
}

func TestLocalRegistrationAdvertisesConfiguredFailureDomain(t *testing.T) {
	discovery := NewServiceDiscoveryWithFailureDomain(nil, "node-1", "raft:9001", "client:9000", "rack-2")
	provider, ok := discovery.(LocalRegistrationProvider)
	require.True(t, ok)
	payload, err := provider.LocalRegistrationPayload()
	require.NoError(t, err)
	var info fsm.BrokerInfo
	require.NoError(t, json.Unmarshal(payload, &info))
	require.Equal(t, "rack-2", info.FailureDomain)
}

func TestServiceDiscovery_NodeOperations(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	t.Run("AddNode - Not Leader", func(t *testing.T) {
		rm.isLeader = false
		rm.On("GetLeaderAddress").Return("leader:9001").Once()
		leader, err := sd.AddNode("node2", "localhost:9002")
		assert.Error(t, err)
		assert.Equal(t, "leader:9001", leader)
		rm.AssertExpectations(t)
	})

	t.Run("AddNode - Success", func(t *testing.T) {
		rm.isLeader = true
		rm.On("GetLeaderAddress").Return("localhost:9001").Once()
		rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: raft.Configuration{}}).Once()
		rm.On("AddVoterAtIndex", "node2", "localhost:9002", uint64(1)).Run(func(mock.Arguments) {
			broker := rm.mockFSM.GetBroker("node2")
			require.NotNil(t, broker, "registration must commit before membership changes")
			require.Equal(t, "new-process", broker.IncarnationID)
			require.Equal(t, fsm.RecoveryProtocolVersionCurrent, broker.RecoveryProtocol)
		}).Return(nil).Once()
		rm.On("ApplyCommand", "REGISTER", mock.Anything).Return(nil).Once()

		registration := voterRegistration(rm.mockFSM)
		leader, err := sd.(*serviceDiscovery).AddNodeWithRegistration("node2", "localhost:9002", 0, &registration)
		assert.NoError(t, err)
		assert.Equal(t, "localhost:9001", leader)

		brokers := rm.mockFSM.GetBrokers()
		assert.Len(t, brokers, 1)
		assert.Equal(t, "node2", brokers[0].ID)
		rm.AssertExpectations(t)
	})

	t.Run("RemoveNode - Success", func(t *testing.T) {
		rm.isLeader = true
		rm.On("GetLeaderAddress").Return("localhost:9001").Once()
		rm.On("RemoveServer", "node2").Return(nil).Once()
		rm.On("ApplyCommand", "DEREGISTER", mock.Anything).Return(nil).Once()

		leader, err := sd.RemoveNode("node2")
		assert.NoError(t, err)
		assert.Equal(t, "localhost:9001", leader)

		brokers := rm.mockFSM.GetBrokers()
		assert.Len(t, brokers, 1)
		assert.Equal(t, "inactive", brokers[0].Status)
		rm.AssertExpectations(t)
	})
}

func TestServiceDiscoveryExistingVoterJoinIsMembershipNoOp(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.On("GetLeaderAddress").Return("leader:9001").Once()
	rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: raft.Configuration{Servers: []raft.Server{
		{ID: "node2", Address: "localhost:9002", Suffrage: raft.Voter},
	}}}).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	leader, err := sd.AddNodeWithTransactionCoordinatorShards("node2", "localhost:9002", 0)

	assert.NoError(t, err)
	assert.Equal(t, "leader:9001", leader)
	rm.AssertNotCalled(t, "AddVoter", mock.Anything, mock.Anything)
	rm.AssertNotCalled(t, "ApplyCommand", "REGISTER", mock.Anything)
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryExistingVoterJoinRejectsAddressChange(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.On("GetLeaderAddress").Return("leader:9001").Once()
	rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: raft.Configuration{Servers: []raft.Server{
		{ID: "node2", Address: "localhost:9002", Suffrage: raft.Voter},
	}}}).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	_, err := sd.AddNodeWithTransactionCoordinatorShards("node2", "localhost:9999", 0)

	assert.ErrorContains(t, err, "already belongs to raft")
	rm.AssertNotCalled(t, "AddVoter", mock.Anything, mock.Anything)
	rm.AssertNotCalled(t, "ApplyCommand", "REGISTER", mock.Anything)
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryRejectsMismatchedTransactionCoordinatorShardCountBeforeAddingVoter(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSMWithTransactionCoordinatorShards(nil, nil, 7)
	rm.isLeader = true
	rm.On("GetLeaderAddress").Return("localhost:9001").Once()
	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")

	leader, err := sd.AddNodeWithTransactionCoordinatorShards("node2", "localhost:9002", 8)
	assert.Equal(t, "localhost:9001", leader)
	assert.ErrorContains(t, err, "configured=8 cluster=7")
	rm.AssertNotCalled(t, "AddVoter", mock.Anything, mock.Anything)
	rm.AssertExpectations(t)
}

func TestServiceDiscovery_Heartbeat(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	isr := new(MockISRManager)
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	rm.On("GetISRManager").Return(isr)
	isr.On("UpdateHeartbeat", "node1").Return()

	sd.UpdateHeartbeat("node1")

	rm.AssertExpectations(t)
	isr.AssertExpectations(t)
}

func TestServiceDiscovery_DiscoverBrokers(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	// Register two brokers directly in FSM
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node1","addr":"localhost:9001","status":"active"}`)})
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node2","addr":"localhost:9002","status":"active"}`)})

	brokers, err := sd.DiscoverBrokers()
	assert.NoError(t, err)
	assert.Len(t, brokers, 2)
}

func TestServiceDiscovery_RemoveNode_NotLeader(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.isLeader = false
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	rm.On("GetLeaderAddress").Return("leader:9001").Once()

	leader, err := sd.RemoveNode("node2")
	assert.Error(t, err)
	assert.Equal(t, "leader:9001", leader)
}

func TestServiceDiscovery_Heartbeat_NilISRManager(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	sd := NewServiceDiscovery(rm, "node1", "localhost:9001", "")

	rm.On("GetISRManager").Return(nil)

	// Should not panic
	sd.UpdateHeartbeat("node1")
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryReconcileMarksHeartbeatExpiredBrokerInactive(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node1","addr":"localhost:9001","status":"active"}`)})
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node2","addr":"localhost:9002","status":"active"}`)})
	configuration := raft.Configuration{Servers: []raft.Server{
		{ID: "node1", Address: "localhost:9001"},
		{ID: "node2", Address: "localhost:9002"},
	}}
	rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: configuration}).Once()
	rm.On("ApplyCommand", "DEREGISTER", mock.Anything).Return(nil).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	sd.livenessMu.Lock()
	sd.leaderSince = time.Now().Add(-2 * sd.heartbeatTimeout)
	sd.livenessMu.Unlock()
	sd.Reconcile()

	assert.Equal(t, "inactive", rm.mockFSM.GetBroker("node2").Status)
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryLeaderGraceDefersMembershipTransition(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node1","addr":"localhost:9001","status":"active"}`)})
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node2","addr":"localhost:9002","status":"active"}`)})
	configuration := raft.Configuration{Servers: []raft.Server{{ID: "node1", Address: "localhost:9001"}, {ID: "node2", Address: "localhost:9002"}}}
	rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: configuration}).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	sd.Reconcile()

	assert.Equal(t, "active", rm.mockFSM.GetBroker("node2").Status)
	rm.AssertNotCalled(t, "ApplyCommand", "DEREGISTER", mock.Anything)
	rm.AssertExpectations(t)
}

type termDiscoveryRaft struct {
	*ComprehensiveMockRaftManager
	term uint64
}

func (r *termDiscoveryRaft) LeaderTerm() (uint64, bool) {
	return r.term, r.IsLeader()
}

func TestServiceDiscoveryReelectionGrace(t *testing.T) {
	for _, duringRead := range []bool{false, true} {
		name := "between reconciliations"
		if duringRead {
			name = "during configuration read"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rm := &termDiscoveryRaft{&ComprehensiveMockRaftManager{isLeader: true, mockFSM: fsm.NewBrokerFSM(nil, nil)}, 7}
				require.Nil(t, rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"peer","addr":"localhost:9002","status":"active"}`)}))
				config := staticConfigurationFuture{configuration: raft.Configuration{Servers: []raft.Server{
					{ID: "peer", Address: "localhost:9002"},
				}}}
				rm.On("GetConfiguration").Return(config).Once()
				rm.On("ApplyCommand", "DEREGISTER", mock.Anything).Return(nil).Once()
				sd := NewServiceDiscoveryImpl(rm, "local", "localhost:9001", "")
				sd.Reconcile()
				time.Sleep(sd.heartbeatTimeout + time.Second)

				// A short follower interval can pass without any follower reconciliation.
				if duringRead {
					rm.On("GetConfiguration").Run(func(mock.Arguments) { rm.term++ }).Return(config).Once()
					sd.Reconcile()
					require.Equal(t, "active", rm.mockFSM.GetBroker("peer").Status)
				} else {
					rm.term++
				}
				rm.On("GetConfiguration").Return(config).Times(3)
				sd.Reconcile()
				require.Equal(t, "active", rm.mockFSM.GetBroker("peer").Status)
				time.Sleep(sd.heartbeatTimeout)
				sd.Reconcile()
				require.Equal(t, "active", rm.mockFSM.GetBroker("peer").Status)
				rm.AssertNotCalled(t, "ApplyCommand", "DEREGISTER", mock.Anything)

				// Same-term ticks must not prolong grace beyond the timeout.
				time.Sleep(time.Nanosecond)
				sd.Reconcile()
				require.Equal(t, "inactive", rm.mockFSM.GetBroker("peer").Status)
				rm.AssertExpectations(t)
			})
		})
	}
}

func TestServiceDiscoveryFollowerTickClearsGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := &ComprehensiveMockRaftManager{mockFSM: fsm.NewBrokerFSM(nil, nil)}
		sd := NewServiceDiscoveryImpl(rm, "local", "localhost:9001", "")
		sd.leaderSince = time.Now()
		sd.StartReconciler(t.Context())
		defer sd.StopReconciler()
		time.Sleep(time.Second)
		synctest.Wait()
		require.True(t, sd.leaderSince.IsZero())
		rm.AssertNotCalled(t, "GetConfiguration")
	})
}

func TestServiceDiscoveryRegistrationGraceDefersInactiveTransitionUntilHeartbeat(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	registered := time.Now()
	payload, err := json.Marshal(fsm.BrokerInfo{
		ID: "node2", Addr: "localhost:9002", Status: "active", LastSeen: registered,
	})
	require.NoError(t, err)
	require.Nil(t, rm.mockFSM.Apply(&raft.Log{Data: append([]byte("REGISTER:"), payload...)}))
	configuration := raft.Configuration{Servers: []raft.Server{{ID: "node2", Address: "localhost:9002"}}}
	rm.On("GetConfiguration").Return(staticConfigurationFuture{configuration: configuration}).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	sd.livenessMu.Lock()
	sd.leaderSince = registered.Add(-2 * sd.heartbeatTimeout)
	sd.livenessMu.Unlock()
	sd.Reconcile()

	assert.Equal(t, "active", rm.mockFSM.GetBroker("node2").Status)
	assert.False(t, sd.brokerAlive(fsm.BrokerInfo{
		ID: "node3", LastSeen: registered.Add(2 * sd.heartbeatTimeout),
	}), "an unbounded future registration timestamp must not extend liveness")
	rm.AssertNotCalled(t, "ApplyCommand", "DEREGISTER", mock.Anything)
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryRejectsFencedHeartbeat(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node2","addr":"localhost:9002","status":"inactive","incarnation_id":"current","incarnation_epoch":2}`)})
	rm.On("GetISRManager").Return(nil).Once()
	rm.On("ApplyCommand", "REGISTER", mock.Anything).Return(nil).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	sd.UpdateHeartbeatWithIncarnation("node2", "stale")
	assert.Equal(t, "inactive", rm.mockFSM.GetBroker("node2").Status)
	sd.UpdateHeartbeatWithIncarnation("node2", "current")
	assert.Equal(t, "active", rm.mockFSM.GetBroker("node2").Status)
	rm.AssertExpectations(t)
}

func TestServiceDiscoveryHeartbeatReactivatesBroker(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node2","addr":"localhost:9002","status":"active"}`)})
	rm.mockFSM.Apply(&raft.Log{Data: []byte(`DEREGISTER:{"id":"node2"}`)})
	isr := new(MockISRManager)
	rm.On("GetISRManager").Return(isr)
	isr.On("UpdateHeartbeat", "node2").Return().Once()
	rm.On("ApplyCommand", "REGISTER", mock.Anything).Return(nil).Once()

	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	sd.UpdateHeartbeat("node2")

	assert.Equal(t, "active", rm.mockFSM.GetBroker("node2").Status)
	rm.AssertExpectations(t)
	isr.AssertExpectations(t)
}

func TestServiceDiscoveryLifecycleFencesUnavailableAndStaleBrokers(t *testing.T) {
	withoutRaft := NewServiceDiscoveryImpl(nil, "node1", "localhost:9001", "")
	assert.NotEmpty(t, withoutRaft.BrokerIncarnationID())
	assert.ErrorContains(t, withoutRaft.Deregister(), "fsm_unavailable")
	assert.NoError(t, withoutRaft.ValidateHeartbeat("node1", "stale"))
	withoutRaft.UpdateHeartbeatWithIncarnation("node1", "stale")
	withoutRaft.Reconcile()
	_, err := withoutRaft.FetchReplicaCatchup(fsm.ReplicaCatchupRequest{Topic: "orders", Partition: 0})
	assert.ErrorContains(t, err, "FSM is unavailable")
	_, err = marshalBrokerDeregistration(nil)
	assert.ErrorContains(t, err, "requires current broker metadata")
	_, err = marshalBrokerDeregistration(&fsm.BrokerInfo{})
	assert.ErrorContains(t, err, "requires current broker metadata")

	rm := new(ComprehensiveMockRaftManager)
	rm.isLeader = true
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	sd := NewServiceDiscoveryImpl(rm, "node1", "localhost:9001", "")
	assert.ErrorContains(t, sd.Deregister(), "registration_not_found")
	assert.ErrorContains(t, sd.ValidateHeartbeat("missing", "process"), "registration_not_found")

	rm.mockFSM.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"node1","addr":"localhost:9001","status":"active","incarnation_id":"current"}`)})
	assert.ErrorContains(t, sd.Deregister(), "incarnation_mismatch")
	assert.ErrorContains(t, sd.ValidateHeartbeat("node1", "stale"), "incarnation_mismatch")
}

func TestServiceDiscoveryReplicaCatchupSourceAndFollowerReconcileFences(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	metadata := fsm.PartitionMetadata{
		Leader: "leader", LeaderEpoch: 1, LifecycleEpoch: 1,
		CommittedHWM: 1, CommittedHWMKnown: true, PartitionCount: 1,
		Replicas: []string{"leader", "follower"}, ISR: []string{"leader"},
	}
	payload, err := json.Marshal(metadata)
	assert.NoError(t, err)
	assert.Nil(t, rm.mockFSM.Apply(&raft.Log{Data: append([]byte("PARTITION:orders-0:"), payload...)}))

	sd := NewServiceDiscoveryImpl(rm, "follower", "localhost:9002", "")
	_, err = sd.FetchReplicaCatchup(fsm.ReplicaCatchupRequest{Topic: "orders", Partition: 0, Leader: "leader"})
	assert.ErrorContains(t, err, "not selected catch-up source")
	_, err = sd.FetchReplicaCatchup(fsm.ReplicaCatchupRequest{Topic: "missing", Partition: 0})
	assert.ErrorContains(t, err, "partition metadata not found")

	sd.leaderSince = time.Now()
	rm.isLeader = false
	sd.Reconcile()
	assert.True(t, sd.leaderSince.IsZero())
}

// The service's first context check succeeds; the FSM fence must observe the
// next cancellation. Calling the compatibility wrapper would lose this context.
type catchupForwardContext struct {
	context.Context
	cancel context.CancelFunc
}

func (c *catchupForwardContext) Done() <-chan struct{} {
	c.cancel()
	return c.Context.Done()
}
func TestServiceDiscoveryForwardsCatchupContextToFSM(t *testing.T) {
	rm := new(ComprehensiveMockRaftManager)
	rm.mockFSM = fsm.NewBrokerFSM(nil, nil)
	metadata := fsm.PartitionMetadata{Leader: "leader", LeaderEpoch: 1, LifecycleEpoch: 1, CommittedHWMKnown: true, PartitionCount: 1, Replicas: []string{"leader", "follower"}, ISR: []string{"leader"}}
	payload, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.Nil(t, rm.mockFSM.Apply(&raft.Log{Data: append([]byte("PARTITION:orders-0:"), payload...)}))
	sd := NewServiceDiscoveryImpl(rm, "leader", "localhost:9001", "")
	api, ok := any(sd).(ContextReplicaCatchupSource)
	require.True(t, ok)
	parent, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &catchupForwardContext{Context: parent, cancel: cancel}
	_, err = api.FetchReplicaCatchupContext(ctx, fsm.ReplicaCatchupRequest{Topic: "orders", Leader: "leader"})
	require.ErrorIs(t, err, context.Canceled)
}
