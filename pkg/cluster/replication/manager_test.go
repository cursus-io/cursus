package replication

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type countingLogStore struct {
	raft.LogStore
	reads atomic.Int64
}

func (s *countingLogStore) GetLog(index uint64, entry *raft.Log) error {
	s.reads.Add(1)
	return s.LogStore.GetLog(index, entry)
}

type mutableRaftStats struct {
	mu    sync.RWMutex
	stats map[string]string
}

func (s *mutableRaftStats) Stats() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]string, len(s.stats))
	for key, value := range s.stats {
		result[key] = value
	}
	return result
}

func (s *mutableRaftStats) set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stats[key] = value
}

type fakeRecoveredPartitionFSM struct {
	mu            sync.RWMutex
	applied       uint64
	pending       bool
	finalized     bool
	finalizeCount int
	finalizeErr   error
	validateErr   error
}

func (f *fakeRecoveredPartitionFSM) AppliedIndex() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied
}

func (f *fakeRecoveredPartitionFSM) HasPendingPartitionRecovery() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.pending
}

func (f *fakeRecoveredPartitionFSM) FinalizeRecoveredPartitions() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.finalizeErr != nil {
		return f.finalizeErr
	}
	f.finalized = true
	f.finalizeCount++
	f.pending = false
	return nil
}

func (f *fakeRecoveredPartitionFSM) ValidateLocalLeaderLogs(string) error {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.validateErr
}

func (f *fakeRecoveredPartitionFSM) setApplied(index uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = index
}

func (f *fakeRecoveredPartitionFSM) setPending(pending bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending = pending
}

func (f *fakeRecoveredPartitionFSM) setFinalizeError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finalizeErr = err
}

func (f *fakeRecoveredPartitionFSM) setValidateError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.validateErr = err
}

func (f *fakeRecoveredPartitionFSM) wasFinalized() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.finalized
}

func (f *fakeRecoveredPartitionFSM) finalizations() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.finalizeCount
}

type MockRaft struct {
	mock.Mock
}

func (m *MockRaft) Apply(data []byte, timeout time.Duration) raft.ApplyFuture {
	args := m.Called(data, timeout)
	return args.Get(0).(raft.ApplyFuture)
}

func (m *MockRaft) AddVoter(id raft.ServerID, addr raft.ServerAddress, index uint64, timeout time.Duration) raft.IndexFuture {
	args := m.Called(id, addr, index, timeout)
	return args.Get(0).(raft.IndexFuture)
}

func (m *MockRaft) RemoveServer(id raft.ServerID, index uint64, timeout time.Duration) raft.IndexFuture {
	args := m.Called(id, index, timeout)
	return args.Get(0).(raft.IndexFuture)
}

func (m *MockRaft) Leader() raft.ServerAddress {
	return raft.ServerAddress(m.Called().String(0))
}

func (m *MockRaft) CurrentTerm() uint64 {
	return m.Called().Get(0).(uint64)
}

func TestLeaderTermRequiresStableRaftLeadership(t *testing.T) {
	r := new(MockRaft)
	rm := &RaftReplicationManager{raft: r}
	_, ok := rm.LeaderTerm()
	require.False(t, ok)
	rm.isLeader.Store(true)

	r.On("CurrentTerm").Return(uint64(7)).Times(2)
	r.On("State").Return(raft.Follower).Once()
	_, ok = rm.LeaderTerm()
	require.False(t, ok, "cached leadership can lag behind Raft")

	r.On("State").Return(raft.Leader).Twice()
	r.On("CurrentTerm").Return(uint64(8)).Times(3)
	_, ok = rm.LeaderTerm()
	require.False(t, ok, "term changed during the state read")
	term, ok := rm.LeaderTerm()
	require.True(t, ok)
	require.Equal(t, uint64(8), term)
	r.AssertExpectations(t)
}

func (m *MockRaft) State() raft.RaftState {
	return m.Called().Get(0).(raft.RaftState)
}

func (m *MockRaft) GetConfiguration() raft.ConfigurationFuture {
	return m.Called().Get(0).(raft.ConfigurationFuture)
}

func (m *MockRaft) BootstrapCluster(cfg raft.Configuration) raft.Future {
	return m.Called(cfg).Get(0).(raft.Future)
}

func (m *MockRaft) LeadershipTransfer() raft.Future {
	return m.Called().Get(0).(raft.Future)
}

func (m *MockRaft) Shutdown() raft.Future {
	return m.Called().Get(0).(raft.Future)
}

func TestTransferLeadershipOnlyWhenLeader(t *testing.T) {
	raftNode := &MockRaft{}
	manager := &RaftReplicationManager{raft: raftNode}
	require.NoError(t, manager.TransferLeadership())

	future := &MockIndexFuture{}
	future.On("Error").Return(nil).Once()
	raftNode.On("LeadershipTransfer").Return(future).Once()
	manager.isLeader.Store(true)
	require.NoError(t, manager.TransferLeadership())
	raftNode.AssertExpectations(t)
	future.AssertExpectations(t)
}

func (m *MockRaft) Stats() map[string]string {
	return m.Called().Get(0).(map[string]string)
}

type MockApplyFuture struct {
	mock.Mock
}

func (m *MockApplyFuture) Error() error          { return m.Called().Error(0) }
func (m *MockApplyFuture) Response() interface{} { return m.Called().Get(0) }
func (m *MockApplyFuture) Index() uint64         { return 0 }

type MockIndexFuture struct {
	mock.Mock
}

func (m *MockIndexFuture) Error() error  { return m.Called().Error(0) }
func (m *MockIndexFuture) Index() uint64 { return 0 }

func TestBuildRaftConfigMapsSnapshotSettings(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.RaftSnapshotIntervalMS = 250
	cfg.RaftSnapshotThreshold = 16
	cfg.RaftTrailingLogs = 0

	got, err := buildRaftConfig(cfg, "broker-1")
	assert.NoError(t, err)
	assert.Equal(t, 250*time.Millisecond, got.SnapshotInterval)
	assert.Equal(t, uint64(16), got.SnapshotThreshold)
	assert.Equal(t, uint64(0), got.TrailingLogs)
}

func TestBuildRaftConfigDefaultsMatchHashicorp(t *testing.T) {
	got, err := buildRaftConfig(config.DefaultConfig(), "broker-1")
	assert.NoError(t, err)
	want := raft.DefaultConfig()
	assert.Equal(t, want.SnapshotInterval, got.SnapshotInterval)
	assert.Equal(t, want.SnapshotThreshold, got.SnapshotThreshold)
	assert.Equal(t, want.TrailingLogs, got.TrailingLogs)
}

func TestBuildRaftConfigRejectsUnsafeSnapshotSettings(t *testing.T) {
	tests := []struct {
		name string
		edit func(*config.Config)
		want string
	}{
		{
			name: "interval below library minimum",
			edit: func(cfg *config.Config) { cfg.RaftSnapshotIntervalMS = 4 },
			want: "raft_snapshot_interval_ms",
		},
		{
			name: "zero threshold",
			edit: func(cfg *config.Config) { cfg.RaftSnapshotThreshold = 0 },
			want: "raft_snapshot_threshold",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := config.DefaultConfig()
			test.edit(cfg)
			_, err := buildRaftConfig(cfg, "broker-1")
			assert.ErrorContains(t, err, test.want)
		})
	}
}

func TestLocalPartitionsNeedRecoveryFenceIgnoresEmptyTopicDefinitions(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	topicManager := topic.NewTopicManager(cfg, &FakeHandlerProvider{}, nil)
	t.Cleanup(topicManager.Stop)
	require.NoError(t, topicManager.CreateTopic("empty-internal", 1, false, false))

	require.False(t, localPartitionsNeedRecoveryFence(topicManager))
}

func TestLocalPartitionsNeedRecoveryFenceProtectsPersistedWatermark(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	topicManager := topic.NewTopicManager(cfg, &FakeHandlerProvider{}, nil)
	t.Cleanup(topicManager.Stop)
	require.NoError(t, topicManager.CreateTopic("orders", 1, false, false))
	partition, err := topicManager.GetTopic("orders").GetPartition(0)
	require.NoError(t, err)
	partition.SetHWM(1)

	require.True(t, localPartitionsNeedRecoveryFence(topicManager))
}

func TestLocalPartitionsNeedRecoveryFenceProtectsUncommittedTail(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.EnabledDistribution = true
	topicManager := topic.NewTopicManager(cfg, &FakeHandlerProvider{}, nil)
	t.Cleanup(topicManager.Stop)
	require.NoError(t, topicManager.CreateTopic("orders", 1, false, false))
	partition, err := topicManager.GetTopic("orders").GetPartition(0)
	require.NoError(t, err)
	require.NoError(t, partition.ApplyReplicaHWM(0))
	require.NoError(t, partition.EnqueueBatchLeader([]types.Message{{Payload: "tail"}}))
	require.Zero(t, partition.GetHWM())

	require.True(t, localPartitionsNeedRecoveryFence(topicManager))
}

func TestHighestFSMCommandIndexIgnoresNonCommandEntries(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLogs([]*raft.Log{
		{Index: 6, Type: raft.LogCommand, Data: []byte("PARTITION_COMMIT:{}")},
		{Index: 7, Type: raft.LogConfiguration},
		{Index: 8, Type: raft.LogBarrier},
	}))
	index, err := highestFSMCommandIndex(store, 5, 8)
	require.NoError(t, err)
	require.Equal(t, uint64(6), index)
}

func TestAwaitRecoveredPartitionReplayResetsTimeoutOnProgress(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLogs([]*raft.Log{
		{Index: 6, Type: raft.LogCommand, Data: []byte("PARTITION_COMMIT:{}")},
		{Index: 7, Type: raft.LogBarrier},
		{Index: 8, Type: raft.LogBarrier},
	}))
	stats := &mutableRaftStats{stats: map[string]string{
		"last_snapshot_index": "5",
		"commit_index":        "8",
		"last_log_index":      "6",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{pending: true}

	go func() {
		time.Sleep(600 * time.Millisecond)
		stats.set("last_log_index", "7")
		time.Sleep(600 * time.Millisecond)
		stats.set("last_log_index", "8")
		brokerFSM.setApplied(6)
	}()

	err := awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second)
	require.NoError(t, err)
	require.True(t, brokerFSM.wasFinalized())
}

func TestAwaitRecoveredPartitionReplayReportsStalledIndexes(t *testing.T) {
	store := raft.NewInmemStore()
	stats := &mutableRaftStats{stats: map[string]string{
		"last_snapshot_index": "5",
		"commit_index":        "8",
		"last_log_index":      "6",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{pending: true, applied: 5}

	err := awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", 20*time.Millisecond)
	require.ErrorContains(t, err, "without progress")
	require.ErrorContains(t, err, "snapshot_index=5")
	require.ErrorContains(t, err, "commit_index=8")
	require.ErrorContains(t, err, "last_log_index=6")
	require.ErrorContains(t, err, "applied_index=5")
}

func TestAwaitRecoveredPartitionReplayUsesInstalledSnapshotCoverage(t *testing.T) {
	for _, test := range []struct {
		name, commit string
		complete     bool
	}{
		{"snapshot covers commit despite compacted log", "42", true},
		{"missing committed tail remains fenced", "43", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &countingLogStore{LogStore: raft.NewInmemStore()}
			stats := &mutableRaftStats{stats: map[string]string{
				"state": raft.Follower.String(), "last_contact": "1ms",
				"last_snapshot_index": "42", "commit_index": test.commit, "last_log_index": "28",
			}}
			brokerFSM := &fakeRecoveredPartitionFSM{pending: true, applied: 42}
			err := awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-3", 30*time.Millisecond)
			if test.complete {
				require.NoError(t, err)
				require.True(t, brokerFSM.wasFinalized())
				require.Zero(t, store.reads.Load(), "snapshot-covered history must not be reread")
			} else {
				require.ErrorContains(t, err, "without progress")
				require.False(t, brokerFSM.wasFinalized())
			}
		})
	}
}

func TestAwaitRecoveredPartitionReplayScansStableCommitRangeOnce(t *testing.T) {
	baseStore := raft.NewInmemStore()
	require.NoError(t, baseStore.StoreLogs([]*raft.Log{
		{Index: 6, Type: raft.LogCommand, Data: []byte("PARTITION_COMMIT:{}")},
		{Index: 7, Type: raft.LogBarrier},
		{Index: 8, Type: raft.LogBarrier},
	}))
	store := &countingLogStore{LogStore: baseStore}
	stats := &mutableRaftStats{stats: map[string]string{
		"last_snapshot_index": "5",
		"commit_index":        "8",
		"last_log_index":      "8",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{pending: true, applied: 5}

	go func() {
		time.Sleep(100 * time.Millisecond)
		brokerFSM.setApplied(6)
	}()

	err := awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second)
	require.NoError(t, err)
	require.Equal(t, int64(3), store.reads.Load())
}

func TestAwaitRecoveredPartitionReplayWaitsForRaftAuthority(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLog(&raft.Log{
		Index: 6, Type: raft.LogCommand, Data: []byte("PARTITION_COMMIT:{}"),
	}))
	stats := &mutableRaftStats{stats: map[string]string{
		"state":               raft.Follower.String(),
		"last_contact":        "never",
		"last_snapshot_index": "5",
		"commit_index":        "6",
		"last_log_index":      "6",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{pending: true, applied: 6}

	done := make(chan error, 1)
	go func() {
		done <- awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second)
	}()
	select {
	case err := <-done:
		t.Fatalf("recovery finalized before Raft authority was known: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	stats.set("last_contact", "1ms")
	require.NoError(t, <-done)
	require.True(t, brokerFSM.wasFinalized())
}

func TestAwaitRecoveredPartitionReplayWaitsForPartitionAuthority(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLog(&raft.Log{Index: 1, Type: raft.LogConfiguration}))
	stats := &mutableRaftStats{stats: map[string]string{
		"state":               raft.Follower.String(),
		"last_contact":        "1ms",
		"last_snapshot_index": "0",
		"commit_index":        "1",
		"last_log_index":      "1",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{
		pending:     true,
		finalizeErr: fsm.ErrRecoveredPartitionAuthorityPending,
	}

	done := make(chan error, 1)
	go func() {
		done <- awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second)
	}()
	select {
	case err := <-done:
		t.Fatalf("recovery stopped while partition authority was still pending: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	require.NoError(t, store.StoreLog(&raft.Log{
		Index: 2, Type: raft.LogCommand, Data: []byte("PARTITION_COMMIT:{}"),
	}))
	stats.set("commit_index", "2")
	stats.set("last_log_index", "2")
	brokerFSM.setApplied(2)
	brokerFSM.setFinalizeError(nil)
	require.NoError(t, <-done)
	require.True(t, brokerFSM.wasFinalized())
}

func TestAwaitRecoveredPartitionReplayKeepsFenceOnLeaderLogValidationFailure(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLog(&raft.Log{Index: 1, Type: raft.LogConfiguration}))
	stats := &mutableRaftStats{stats: map[string]string{
		"state":               raft.Follower.String(),
		"last_contact":        "1ms",
		"last_snapshot_index": "0",
		"commit_index":        "1",
		"last_log_index":      "1",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{
		pending:     true,
		applied:     1,
		validateErr: errors.New("missing committed leader range"),
	}

	err := awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second)
	require.ErrorContains(t, err, "missing committed leader range")
	require.True(t, brokerFSM.HasPendingPartitionRecovery())
	require.Zero(t, brokerFSM.finalizations())

	brokerFSM.setValidateError(nil)
	require.NoError(t, awaitRecoveredPartitionReplay(context.Background(), stats, store, brokerFSM, "broker-1", time.Second))
	require.False(t, brokerFSM.HasPendingPartitionRecovery())
	require.Equal(t, 1, brokerFSM.finalizations())
}

func TestWatchRecoveredPartitionReplayFinalizesRecoveryRaisedAfterStartup(t *testing.T) {
	store := raft.NewInmemStore()
	require.NoError(t, store.StoreLog(&raft.Log{Index: 1, Type: raft.LogConfiguration}))
	stats := &mutableRaftStats{stats: map[string]string{
		"state":               raft.Follower.String(),
		"last_contact":        "1ms",
		"last_snapshot_index": "0",
		"commit_index":        "1",
		"last_log_index":      "1",
	}}
	brokerFSM := &fakeRecoveredPartitionFSM{applied: 1}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		watchRecoveredPartitionReplay(ctx, stats, store, brokerFSM, "broker-1", time.Millisecond, time.Second)
	}()

	brokerFSM.setPending(true)
	require.Eventually(t, func() bool {
		return brokerFSM.finalizations() == 1
	}, time.Second, time.Millisecond)

	// Installing another leader snapshot must raise and close a fresh fence;
	// the watcher is a lifetime responsibility rather than a startup-only wait.
	brokerFSM.setPending(true)
	require.Eventually(t, func() bool {
		return brokerFSM.finalizations() == 2
	}, time.Second, time.Millisecond)

	cancel()
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond)
}

func TestRaftReplicationManagerGetRaftStatus(t *testing.T) {
	mr := new(MockRaft)
	mr.On("Stats").Return(map[string]string{
		"state":               "Follower",
		"applied_index":       "41",
		"commit_index":        "42",
		"last_log_index":      "43",
		"last_snapshot_index": "40",
		"last_snapshot_term":  "3",
	})
	rm := &RaftReplicationManager{raft: mr}

	got, err := rm.GetRaftStatus()
	assert.NoError(t, err)
	assert.Equal(t, RaftStatus{
		State: "Follower", AppliedIndex: 41, CommitIndex: 42, LastLogIndex: 43,
		LastSnapshotIndex: 40, LastSnapshotTerm: 3,
	}, got)
}

func TestRaftReplicationManagerGetRaftStatusRejectsMissingOrBlankState(t *testing.T) {
	for _, test := range []struct {
		name  string
		state map[string]string
	}{
		{name: "missing", state: map[string]string{}},
		{name: "blank", state: map[string]string{"state": "  "}},
	} {
		t.Run(test.name, func(t *testing.T) {
			mr := new(MockRaft)
			mr.On("Stats").Return(test.state)
			rm := &RaftReplicationManager{raft: mr}
			_, err := rm.GetRaftStatus()
			assert.ErrorContains(t, err, "state")
		})
	}
}

func TestRaftReplicationManagerGetRaftStatusRejectsInvalidStats(t *testing.T) {
	mr := new(MockRaft)
	mr.On("Stats").Return(map[string]string{"state": "Follower", "applied_index": "not-a-number"})
	rm := &RaftReplicationManager{raft: mr}
	_, err := rm.GetRaftStatus()
	assert.ErrorContains(t, err, "applied_index")
}

func TestRaftReplicationManager_ApplyCommand(t *testing.T) {
	mr := new(MockRaft)
	rm := &RaftReplicationManager{raft: mr}

	fut := new(MockApplyFuture)
	fut.On("Error").Return(nil)
	fut.On("Response").Return(nil)
	mr.On("Apply", mock.MatchedBy(func(b []byte) bool {
		return string(b) == "TEST:data"
	}), 5*time.Second).Return(fut)

	err := rm.ApplyCommand("TEST", []byte("data"))
	assert.NoError(t, err)
}

func TestRaftApplyTimeoutForCommand(t *testing.T) {
	tests := []struct {
		name    string
		command string
		want    time.Duration
	}{
		{name: "publish", command: "MESSAGE", want: defaultRaftApplyTimeout},
		{name: "commit", command: "PARTITION_COMMIT", want: defaultRaftApplyTimeout},
		{name: "partition", command: "PARTITION", want: defaultRaftApplyTimeout},
		{name: "consumer group", command: "GROUP_SYNC", want: defaultRaftApplyTimeout},
		{name: "consumer offset", command: "OFFSET_SYNC", want: defaultRaftApplyTimeout},
		{name: "topic create", command: "TOPIC", want: defaultRaftApplyTimeout},
		{name: "topic truncate", command: "TOPIC_TRUNCATE", want: topicLifecycleRaftApplyTimeout},
		{name: "topic delete", command: "TOPIC_DELETE", want: topicLifecycleRaftApplyTimeout},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, raftApplyTimeoutForCommand(test.command))
		})
	}
}

func TestRaftReplicationManager_ApplyCommandUsesLifecycleTimeout(t *testing.T) {
	for _, command := range []string{"TOPIC_TRUNCATE", "TOPIC_DELETE"} {
		t.Run(command, func(t *testing.T) {
			mr := new(MockRaft)
			rm := &RaftReplicationManager{raft: mr}
			fut := new(MockApplyFuture)
			fut.On("Error").Return(nil)
			fut.On("Response").Return(nil)
			mr.On("Apply", mock.Anything, topicLifecycleRaftApplyTimeout).Return(fut).Once()

			require.NoError(t, rm.ApplyCommand(command, []byte(`{"topic":"orders"}`)))
			mr.AssertExpectations(t)
		})
	}
}

func TestWaitForApplyFutureTimesOut(t *testing.T) {
	fut := new(MockApplyFuture)
	release := make(chan struct{})
	completed := make(chan struct{})
	fut.On("Error").Run(func(mock.Arguments) {
		<-release
		close(completed)
	}).Return(nil).Once()

	err := waitForApplyFuture(fut, 10*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	close(release)
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("apply future waiter did not finish after release")
	}
	fut.AssertExpectations(t)
}

func TestApplyCommandContextCancelsWaitAfterAdmission(t *testing.T) {
	mr := new(MockRaft)
	rm := &RaftReplicationManager{raft: mr}
	future := new(MockApplyFuture)
	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	future.On("Error").Run(func(mock.Arguments) {
		close(started)
		<-release
	}).Return(nil).Once()
	payload := []byte(`{"topic":"orders","partition":0}`)
	mr.On("Apply", append([]byte("REPLICA_REASSIGN:"), payload...), defaultRaftApplyTimeout).Return(future).Once()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- rm.ApplyCommandContext(ctx, "REPLICA_REASSIGN", payload)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("command was not admitted")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("apply wait did not return on cancellation")
	}
	mr.AssertExpectations(t)
	future.AssertExpectations(t)
}

func TestRaftReplicationManager_ApplyCommandReturnsFSMError(t *testing.T) {
	mr := new(MockRaft)
	rm := &RaftReplicationManager{raft: mr}

	want := errors.New("configuration mismatch")
	fut := new(MockApplyFuture)
	fut.On("Error").Return(nil)
	fut.On("Response").Return(want)
	mr.On("Apply", mock.Anything, 5*time.Second).Return(fut)

	assert.ErrorIs(t, rm.ApplyCommand("REGISTER", []byte("{}")), want)
}

func TestRaftReplicationManager_AddRemoveVoter(t *testing.T) {
	mr := new(MockRaft)
	rm := &RaftReplicationManager{raft: mr, peers: make(map[string]string)}

	t.Run("AddVoter", func(t *testing.T) {
		fut := new(MockIndexFuture)
		fut.On("Error").Return(nil)
		mr.On("AddVoter", raft.ServerID("n1"), raft.ServerAddress("a1"), uint64(0), 10*time.Second).Return(fut)

		err := rm.AddVoter("n1", "a1")
		assert.NoError(t, err)
		assert.Equal(t, "a1", rm.peers["n1"])
	})

	t.Run("RemoveServer", func(t *testing.T) {
		fut := new(MockIndexFuture)
		fut.On("Error").Return(nil)
		mr.On("RemoveServer", raft.ServerID("n1"), uint64(0), 10*time.Second).Return(fut)

		err := rm.RemoveServer("n1")
		assert.NoError(t, err)

		// Ensure the peer is removed from the map.
		// Simply using assert.Empty on value doesn't guarantee the key was deleted if value was "".
		_, exists := rm.peers["n1"]
		assert.False(t, exists, "peer n1 should be removed from the map")
	})
}

func TestConditionalVoterAdmissionPreservesCapturedConfiguration(t *testing.T) {
	mr := new(MockRaft)
	rm := &RaftReplicationManager{raft: mr, peers: make(map[string]string)}
	fut := new(MockIndexFuture)
	fut.On("Error").Return(raft.ErrNotLeader).Once()
	mr.On("AddVoter", raft.ServerID("new"), raft.ServerAddress("new:7000"), uint64(42), 10*time.Second).Return(fut).Once()
	assert.ErrorIs(t, rm.AddVoterAtIndex("new", "new:7000", 42), raft.ErrNotLeader)
	assert.Empty(t, rm.peers)
	mr.AssertExpectations(t)
	fut.AssertExpectations(t)
}

type MockISRManager struct {
	mock.Mock
}

func (m *MockISRManager) HasQuorum(topic string, partition int, minISR int) bool {
	return m.Called(topic, partition, minISR).Bool(0)
}
func (m *MockISRManager) UpdateHeartbeat(id string)                               { m.Called(id) }
func (m *MockISRManager) BuildCatchupProofs() []fsm.ISRCatchupProof               { return nil }
func (m *MockISRManager) SubmitCatchupProofs(string, []fsm.ISRCatchupProof) error { return nil }
func (m *MockISRManager) GetISR(t string, p int) []string                         { return nil }
func (m *MockISRManager) ComputeISR(t string, p int) []string                     { return nil }
func (m *MockISRManager) SetLeader(l bool)                                        { m.Called(l) }
func (m *MockISRManager) Start()                                                  { m.Called() }

func TestRaftReplicationManager_ReplicateWithQuorum(t *testing.T) {
	mr := new(MockRaft)
	mi := new(MockISRManager)
	rm := &RaftReplicationManager{raft: mr, isrManager: mi}

	msg := types.Message{Payload: "hello"}

	t.Run("No Quorum", func(t *testing.T) {
		mi.On("HasQuorum", "t1", 0, 2).Return(false).Once()
		_, err := rm.ReplicateWithQuorum("t1", 0, msg, 2, false, "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "insufficient")
	})

	t.Run("Success", func(t *testing.T) {
		mi.On("HasQuorum", "t1", 0, 1).Return(true).Once()
		fut := new(MockApplyFuture)
		fut.On("Error").Return(nil)
		fut.On("Response").Return(types.AckResponse{Status: "OK"})
		mr.On("Apply", mock.Anything, 5*time.Second).Return(fut)

		resp, err := rm.ReplicateWithQuorum("t1", 0, msg, 1, false, "")
		assert.NoError(t, err)
		assert.Equal(t, "OK", resp.Status)
	})
}
