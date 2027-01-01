package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

type MockStorageHandler struct{}

func (m *MockStorageHandler) ReadMessages(o uint64, max int) ([]types.Message, error) {
	return nil, nil
}
func (m *MockStorageHandler) GetAbsoluteOffset() uint64      { return 0 }
func (m *MockStorageHandler) GetFirstOffset() uint64         { return 0 }
func (m *MockStorageHandler) GetFlushedOffset() uint64       { return 0 }
func (m *MockStorageHandler) GetLatestOffset() uint64        { return 0 }
func (m *MockStorageHandler) GetSegmentPath(b uint64) string { return "" }
func (m *MockStorageHandler) AppendMessage(t string, p int, msg *types.Message) (uint64, error) {
	return 0, nil
}
func (m *MockStorageHandler) AppendMessageSync(t string, p int, msg *types.Message) (uint64, error) {
	return 0, nil
}
func (m *MockStorageHandler) AppendMessageWithOffset(t string, p int, msg *types.Message) error {
	return nil
}
func (m *MockStorageHandler) WriteBatch(b []types.DiskMessage) error { return nil }
func (m *MockStorageHandler) TruncateTo(uint64) error                { return nil }
func (m *MockStorageHandler) Flush()                                 {}
func (m *MockStorageHandler) Close() error                           { return nil }

type FakeHandlerProvider struct{}

func (f *FakeHandlerProvider) GetHandler(t string, p int) (types.StorageHandler, error) {
	return &MockStorageHandler{}, nil
}

type MockCommandApplier struct {
	IsLeaderResult bool
	fsm            *fsm.BrokerFSM
}

func (m *MockCommandApplier) ApplyCommand(prefix string, data []byte) error {
	if prefix == "PARTITION" || prefix == "ISR_CATCHUP" || prefix == "ISR_EMPTY_RECOVER" || prefix == "CONSUMER_EMPTY_ISR_CONFLICT" {
		fullData := fmt.Sprintf("%s:%s", prefix, string(data))
		result := m.fsm.Apply(&raft.Log{Data: []byte(fullData)})
		if err, ok := result.(error); ok {
			return err
		}
	}
	return nil
}
func (m *MockCommandApplier) IsLeader() bool { return m.IsLeaderResult }

func TestISRManager_SubmitCatchupProofsFencesIdentityAndAppliesOnLeader(t *testing.T) {
	identityBefore := isrProofMetricValue(ISRProofOutcomeRejected, ISRProofReasonIdentityMismatch)
	appliedBefore := isrProofMetricValue(ISRProofOutcomeAccepted, ISRProofReasonApplied)
	alreadyBefore := isrProofMetricValue(ISRProofOutcomeAccepted, ISRProofReasonAlreadyInISR)
	cfg := &config.Config{LogDir: t.TempDir()}
	tm := topic.NewTopicManager(cfg, &FakeHandlerProvider{}, nil)
	brokerFSM := fsm.NewBrokerFSM(tm, nil)
	for _, id := range []string{"node1", "node2"} {
		data, err := json.Marshal(fsm.BrokerInfo{ID: id, Status: "active"})
		require.NoError(t, err)
		require.Nil(t, brokerFSM.Apply(&raft.Log{Data: []byte("REGISTER:" + string(data))}))
	}
	definition := topic.DefaultDefinition("orders", nil)
	definition.Partitions = 1
	definition.ReplicationFactor = 2
	command, err := json.Marshal(fsm.TopicCommand{Definition: &definition, LeaderID: "node1"})
	require.NoError(t, err)
	require.Nil(t, brokerFSM.Apply(&raft.Log{Data: []byte("TOPIC:" + string(command))}))

	metadata := brokerFSM.GetPartitionMetadata("orders-0")
	metadata.ISR = []string{"node1"}
	metadata.LeaderEpoch = 3
	metadataData, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.Nil(t, brokerFSM.Apply(&raft.Log{Data: []byte("PARTITION:orders-0:" + string(metadataData))}))

	proof := fsm.ISRCatchupProof{
		Topic: "orders", Partition: 0, BrokerID: "node2",
		CommittedHWM: 0, LocalLEO: 0, LocalHWM: 0,
		LeaderEpoch: 3, LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	applier := &MockCommandApplier{IsLeaderResult: true, fsm: brokerFSM}
	manager := NewISRManager(context.Background(), brokerFSM, "node1", time.Second, applier)

	manager.UpdateHeartbeat("node1")
	manager.UpdateHeartbeat("node2")
	manager.ComputeISR("orders", 0)
	require.Equal(t, []string{"node1"}, brokerFSM.GetPartitionMetadata("orders-0").ISR,
		"heartbeat liveness alone must not re-admit a replica")
	require.Error(t, manager.SubmitCatchupProofs("node1", []fsm.ISRCatchupProof{proof}))
	require.Equal(t, []string{"node1"}, brokerFSM.GetPartitionMetadata("orders-0").ISR)
	require.NoError(t, manager.SubmitCatchupProofs("node2", []fsm.ISRCatchupProof{proof}))
	require.Equal(t, metadata.Replicas, brokerFSM.GetPartitionMetadata("orders-0").ISR)
	require.NoError(t, manager.SubmitCatchupProofs("node2", []fsm.ISRCatchupProof{proof}))
	require.Equal(t, identityBefore+1, isrProofMetricValue(ISRProofOutcomeRejected, ISRProofReasonIdentityMismatch))
	require.Equal(t, appliedBefore+1, isrProofMetricValue(ISRProofOutcomeAccepted, ISRProofReasonApplied))
	require.Equal(t, alreadyBefore+1, isrProofMetricValue(ISRProofOutcomeAccepted, ISRProofReasonAlreadyInISR))
}

func newEmptyISRManagerTest(t *testing.T) (*fsm.BrokerFSM, *ISRManager, *MockCommandApplier) {
	return newEmptyISRManagerTestWithProvider(t, &FakeHandlerProvider{})
}

func newEmptyISRManagerTestWithProvider(t *testing.T, provider topic.HandlerProvider) (*fsm.BrokerFSM, *ISRManager, *MockCommandApplier) {
	t.Helper()
	cfg := &config.Config{LogDir: t.TempDir()}
	tm := topic.NewTopicManager(cfg, provider, nil)
	t.Cleanup(tm.Stop)
	state := fsm.NewBrokerFSM(tm, nil)
	for _, id := range []string{"node1", "node2", "node3"} {
		data, err := json.Marshal(fsm.BrokerInfo{
			ID: id, Status: "active", RecoveryProtocol: fsm.RecoveryProtocolVersionCurrent,
			IncarnationID: id + "-process",
		})
		require.NoError(t, err)
		require.Nil(t, state.Apply(&raft.Log{Data: []byte("REGISTER:" + string(data))}))
	}
	definition := topic.DefaultDefinition("orders", nil)
	definition.Partitions = 1
	definition.ReplicationFactor = 3
	command, err := json.Marshal(fsm.TopicCommand{Definition: &definition, LeaderID: "node3"})
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte("TOPIC:" + string(command))}))
	metadata := state.GetPartitionMetadata("orders-0")
	metadata.Leader = "node3"
	metadata.LeaderEpoch = 5
	metadata.ISR = []string{}
	metadata.Replicas = []string{"node1", "node2", "node3"}
	metadata.CommittedHWM = 0
	metadata.CommittedHWMKnown = true
	encoded, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte("PARTITION:orders-0:" + string(encoded))}))
	applier := &MockCommandApplier{IsLeaderResult: true, fsm: state}
	manager := NewISRManager(context.Background(), state, "node1", time.Second, applier, 2)
	return state, manager, applier
}

type stalledEmptyISRStorage struct {
	MockStorageHandler
	started chan struct{}
}

func (s *stalledEmptyISRStorage) CaptureContentGenerationContext(ctx context.Context) (disk.ContentGeneration, error) {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return disk.ContentGeneration{}, ctx.Err()
}

func (s *stalledEmptyISRStorage) CheckContentGenerationContext(ctx context.Context, _ disk.ContentGeneration) error {
	return ctx.Err()
}

type stalledEmptyISRProvider struct{ storage *stalledEmptyISRStorage }

func (p stalledEmptyISRProvider) GetHandler(_ string, _ int) (types.StorageHandler, error) {
	return p.storage, nil
}

func TestISRManagerStalledProofDoesNotStarveHeartbeatOrRaft(t *testing.T) {
	storage := &stalledEmptyISRStorage{started: make(chan struct{}, 1)}
	state, manager, _ := newEmptyISRManagerTestWithProvider(t, stalledEmptyISRProvider{storage})
	manager.Start()
	t.Cleanup(manager.Stop)
	select {
	case <-storage.started:
	case <-time.After(5 * time.Second):
		t.Fatal("proof worker did not enter injected storage stall")
	}
	var maximum time.Duration
	for range 100 {
		started := time.Now()
		require.Empty(t, manager.BuildCatchupProofs())
		manager.UpdateHeartbeat("node2")
		require.True(t, manager.IsBrokerAlive("node2"))
		maximum = max(maximum, time.Since(started))
	}
	t.Logf("100 heartbeat preparation/liveness calls during blocked storage: maximum=%s", maximum)
	require.Less(t, maximum, 250*time.Millisecond)
	completed := make(chan interface{}, 1)
	go func() {
		completed <- state.Apply(&raft.Log{Index: 50, Data: []byte(`REGISTER:{"id":"node4","status":"active"}`)})
	}()
	select {
	case result := <-completed:
		require.Nil(t, result)
		require.Equal(t, uint64(50), state.AppliedIndex())
	case <-time.After(time.Second):
		t.Fatal("Raft apply blocked behind proof storage")
	}
}

func emptyISRManagerProof(state *fsm.BrokerFSM, brokerID, digest string) fsm.ISRCatchupProof {
	broker := state.GetBroker(brokerID)
	return fsm.ISRCatchupProof{
		Topic: "orders", Partition: 0, BrokerID: brokerID,
		CommittedHWM: 0, LocalLEO: 0, LocalHWM: 0,
		LeaderEpoch: 5, LifecycleEpoch: topic.InitialLifecycleEpoch,
		IncarnationID: broker.IncarnationID, IncarnationEpoch: broker.IncarnationEpoch,
		RecoveryProtocol: fsm.IndexedRecoveryProtocolVersion,
		LineagePrefix:    &disk.LineagePrefix{StartOffset: 0, EndOffset: 0, Digest: digest},
	}
}

func TestISRManagerRecoversEmptyISRFromMatchingProofQuorum(t *testing.T) {
	state, manager, _ := newEmptyISRManagerTest(t)
	digest := strings.Repeat("a", 64)
	require.NoError(t, manager.SubmitCatchupProofs("node2", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node2", digest)}))
	require.Empty(t, state.GetPartitionMetadata("orders-0").ISR)
	require.NoError(t, manager.SubmitCatchupProofs("node1", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node1", digest)}))
	metadata := state.GetPartitionMetadata("orders-0")
	require.Equal(t, []string{"node1", "node2"}, metadata.ISR)
	require.Equal(t, "node1", metadata.Leader)
	require.Equal(t, 6, metadata.LeaderEpoch)
	require.NotContains(t, metadata.ISR, "node3", "remaining replicas must use normal catch-up admission")
}

func TestISRManagerRetainsUnpublishedCertifiedProofUntilReceiptWindowExpires(t *testing.T) {
	state, manager, _ := newEmptyISRManagerTest(t)
	manager.heartbeatTimeout = 3 * time.Second
	ordinary := emptyISRManagerProof(state, "node1", strings.Repeat("a", 64))
	certified := ordinary
	certified.ConsumerHistory = &fsm.ConsumerEmptyISRProof{AuthorityDigest: "unpublished"}
	manager.localProofs = []fsm.ISRCatchupProof{ordinary, certified}
	manager.localProofsAt = time.Now().Add(-500 * time.Millisecond)
	// The ordinary proof is consumed. The certified proof cannot currently
	// publish without a live local replay but remains available for retry.
	require.Equal(t, []fsm.ISRCatchupProof{ordinary}, manager.BuildCatchupProofs())
	require.Equal(t, []fsm.ISRCatchupProof{certified}, manager.localProofs)
	manager.localProofsAt = time.Now().Add(-1500 * time.Millisecond)
	require.Empty(t, manager.BuildCatchupProofs())
	require.Len(t, manager.localProofs, 1)
	manager.localProofsAt = time.Now().Add(-4 * time.Second)
	require.Empty(t, manager.BuildCatchupProofs())
	require.Empty(t, manager.localProofs)
}

func TestISRManagerRejectsInvalidOrdinaryEmptyProof(t *testing.T) {
	state, manager, _ := newEmptyISRManagerTest(t)
	proof := emptyISRManagerProof(state, "node1", strings.Repeat("a", 64))
	proof.LeaderEpoch--
	require.ErrorContains(t, manager.SubmitCatchupProofs("node1", []fsm.ISRCatchupProof{proof}), "stale leader epoch")
	require.Empty(t, state.GetPartitionMetadata("orders-0").ISR)
}

func TestISRManagerCertifiedRetryChecksNonselectedConflict(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}
	tm := topic.NewTopicManager(cfg, &FakeHandlerProvider{}, nil)
	t.Cleanup(tm.Stop)
	state := fsm.NewBrokerFSM(tm, nil)
	apply := func(prefix string, data any, index uint64) {
		t.Helper()
		payload, err := json.Marshal(data)
		require.NoError(t, err)
		require.Nil(t, state.Apply(&raft.Log{Data: append([]byte(prefix+":"), payload...), Index: index}))
	}
	ids := []string{"node1", "node2", "node3"}
	for _, id := range ids {
		apply("REGISTER", fsm.BrokerInfo{ID: id, Status: "active", IncarnationID: id + "-process",
			RecoveryProtocol: fsm.RecoveryProtocolVersionCurrent, LifecycleProtocol: fsm.BrokerProtocolVersionCurrent, ConsumerRecoveryDefaultMinISR: 2}, 1)
	}
	definition := topic.DefaultDefinition(config.ConsumerOffsetsTopicName, nil)
	definition.Partitions, definition.ReplicationFactor = 1, 3
	definition.Policy.CleanupPolicy = config.CleanupPolicyCompact
	apply("TOPIC", fsm.TopicCommand{Definition: &definition, LeaderID: "node3"}, 2)
	key := definition.Name + "-0"
	meta := state.GetPartitionMetadata(key)
	meta.ISR = nil
	payload, err := json.Marshal(meta)
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("PARTITION:"+key+":"), payload...), Index: 3}))
	apply("CONSUMER_HISTORY_ACTIVATE", fsm.ConsumerHistoryActivation{Voters: ids}, 4)
	activation, err := state.BuildConsumerEmptyISRActivation(ids)
	require.NoError(t, err)
	apply("CONSUMER_EMPTY_ISR_ACTIVATE", activation, 5)
	definition, _ = state.GetTopicDefinition(config.ConsumerOffsetsTopicName)
	meta = state.GetPartitionMetadata(key)
	authorityBytes, err := json.Marshal(struct {
		Definition *topic.Definition
		Metadata   []fsm.PartitionMetadata
		Revision   uint64
		MinISR     int
	}{&definition, []fsm.PartitionMetadata{*meta}, 5, 2})
	require.NoError(t, err)
	checksum := sha256.Sum256(authorityBytes)
	authority := hex.EncodeToString(checksum[:])
	var proofs []fsm.ISRCatchupProof
	for _, id := range ids {
		broker := state.GetBroker(id)
		proof := fsm.ISRCatchupProof{Topic: definition.Name, Partition: 0, BrokerID: id, LeaderEpoch: meta.LeaderEpoch,
			LifecycleEpoch: meta.LifecycleEpoch, IncarnationID: broker.IncarnationID, IncarnationEpoch: broker.IncarnationEpoch,
			RecoveryProtocol: fsm.ConsumerEmptyISRRecoveryProtocolVersion,
			RetainedPrefix:   &disk.RetainedPrefix{Version: 1, Digest: strings.Repeat("a", 64), HistoryDigest: strings.Repeat("b", 64)},
			ConsumerHistory: &fsm.ConsumerEmptyISRProof{AuthorityDigest: authority, HistoryVectorDigest: strings.Repeat("c", 64),
				ReplayDigest: strings.Repeat("d", 64), LocalWitnessID: strings.Repeat("e", 64)}}
		require.NoError(t, state.ValidateEmptyISRRecoveryProof(proof))
		proofs = append(proofs, proof)
	}
	manager := NewISRManager(context.Background(), state, "node1", time.Second, &MockCommandApplier{IsLeaderResult: true, fsm: state})
	for _, proof := range proofs[:2] {
		require.NoError(t, manager.SubmitCatchupProofs(proof.BrokerID, []fsm.ISRCatchupProof{proof}))
	}
	command, ready, err := state.BuildISREmptyRecoveryCommand(proofs[:2])
	require.NoError(t, err)
	require.True(t, ready)
	manager.emptyPending[key] = command // The first proposal failed before apply.
	contradictory := proofs[2]
	contradictory.ConsumerHistory.ReplayDigest = strings.Repeat("f", 64)
	require.NoError(t, manager.SubmitCatchupProofs(contradictory.BrokerID, []fsm.ISRCatchupProof{contradictory}))
	require.NoError(t, manager.retryPendingEmptyISRRecoveries())
	require.Empty(t, state.GetPartitionMetadata(key).ISR)
	require.ErrorContains(t, state.ValidateEmptyISRRecoveryProof(proofs[0]), "conflicting certified witnesses")
}

func TestISRManagerDoesNotMixDivergentOrExpiredProofs(t *testing.T) {
	state, manager, _ := newEmptyISRManagerTest(t)
	a := strings.Repeat("a", 64)
	b := strings.Repeat("b", 64)
	require.NoError(t, manager.SubmitCatchupProofs("node1", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node1", a)}))
	require.NoError(t, manager.SubmitCatchupProofs("node2", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node2", b)}))
	require.Empty(t, state.GetPartitionMetadata("orders-0").ISR)

	manager.proofMu.Lock()
	stored := manager.emptyProofs["orders-0"]["node1"]
	stored.receivedAt = time.Now().Add(-2 * manager.heartbeatTimeout)
	manager.emptyProofs["orders-0"]["node1"] = stored
	manager.proofMu.Unlock()
	require.NoError(t, manager.SubmitCatchupProofs("node3", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node3", a)}))
	require.Empty(t, state.GetPartitionMetadata("orders-0").ISR, "expired matching proof must not form quorum")
}

type uncertainEmptyISRApply struct {
	base     *MockCommandApplier
	failOnce bool
}

func (a *uncertainEmptyISRApply) IsLeader() bool { return a.base.IsLeader() }
func (a *uncertainEmptyISRApply) ApplyCommand(prefix string, data []byte) error {
	err := a.base.ApplyCommand(prefix, data)
	if err == nil && prefix == "ISR_EMPTY_RECOVER" && a.failOnce {
		a.failOnce = false
		return errors.New("unknown raft apply outcome")
	}
	return err
}

func TestISRManagerRetriesUnknownEmptyISRApplyIdempotently(t *testing.T) {
	state, manager, base := newEmptyISRManagerTest(t)
	manager.applier = &uncertainEmptyISRApply{base: base, failOnce: true}
	digest := strings.Repeat("a", 64)
	require.NoError(t, manager.SubmitCatchupProofs("node1", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node1", digest)}))
	err := manager.SubmitCatchupProofs("node2", []fsm.ISRCatchupProof{emptyISRManagerProof(state, "node2", digest)})
	require.ErrorContains(t, err, "unknown raft apply outcome")
	require.Equal(t, 6, state.GetPartitionMetadata("orders-0").LeaderEpoch)

	require.NoError(t, manager.SubmitCatchupProofs("node1", nil))
	require.Equal(t, 6, state.GetPartitionMetadata("orders-0").LeaderEpoch)
	manager.proofMu.Lock()
	require.Empty(t, manager.emptyPending)
	manager.proofMu.Unlock()
}

func isrProofMetricValue(outcome, reason string) uint64 {
	for _, metric := range ISRProofMetrics() {
		if metric.Outcome == outcome && metric.Reason == reason {
			return metric.Count
		}
	}
	return 0
}

func TestISRManager_Quorum(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}

	hp := &FakeHandlerProvider{}
	tm := topic.NewTopicManager(cfg, hp, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)
	brokerFSM := fsm.NewBrokerFSM(tm, cd)

	topicName := "test-topic"
	partitionID := 0

	for _, id := range []string{"node1", "node2", "node3"} {
		brokerInfo := fsm.BrokerInfo{ID: id, Addr: "127.0.0.1:0", Status: "active", LastSeen: time.Now()}
		data, err := json.Marshal(brokerInfo)
		if err != nil {
			t.Fatalf("failed to marshal broker info: %v", err)
		}
		if result := brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", string(data)))}); result != nil {
			t.Fatalf("failed to register broker: %v", result)
		}
	}

	topicDefinition := topic.DefaultDefinition(topicName, nil)
	topicDefinition.Partitions = 1
	topicPayload := fsm.TopicCommand{Definition: &topicDefinition, LeaderID: "node1"}
	topicData, err := json.Marshal(topicPayload)
	if err != nil {
		t.Fatalf("failed to marshal topic payload: %v", err)
	}
	if err := brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", string(topicData)))}); err != nil {
		t.Fatalf("failed to apply TOPIC command: %v", err)
	}

	if err := tm.CreateTopic(topicName, 1, false, false); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	partitionMetadata := fsm.PartitionMetadata{
		Leader:         "node1",
		LeaderEpoch:    1,
		Replicas:       []string{"node1", "node2", "node3"},
		ISR:            []string{"node1", "node2", "node3"},
		PartitionCount: 1,
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	metaData, err := json.Marshal(partitionMetadata)
	if err != nil {
		t.Fatalf("failed to marshal partition metadata: %v", err)
	}
	key := fmt.Sprintf("%s-%d", topicName, partitionID)
	if err := brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("PARTITION:%s:%s", key, string(metaData)))}); err != nil {
		t.Fatalf("failed to apply PARTITION command: %v", err)
	}

	// Mock applier to act as leader and update FSM
	applier := &MockCommandApplier{IsLeaderResult: true, fsm: brokerFSM}
	isrManager := NewISRManager(context.Background(), brokerFSM, "node1", 100*time.Millisecond, applier)

	// Heartbeat node1 & node2 only
	isrManager.UpdateHeartbeat("node1")
	isrManager.UpdateHeartbeat("node2")

	// ComputeISR calculates currentISR and should apply it to FSM via MockCommandApplier
	isrManager.ComputeISR(topicName, partitionID)

	if !isrManager.HasQuorum(topicName, partitionID, 2) {
		t.Error("Expected quorum to be met (2 in ISR)")
	}

	// heartbeat timeout simulation: wait and only heartbeat node1
	time.Sleep(200 * time.Millisecond)

	isrManager.UpdateHeartbeat("node1")
	isrManager.CleanStaleHeartbeats()

	// ComputeISR calculates [node1] and applies to FSM
	isrManager.ComputeISR(topicName, partitionID)

	isr := isrManager.GetISR(topicName, partitionID)
	if len(isr) != 1 || isr[0] != "node1" {
		t.Errorf("Expected ISR to contain only node1, but got %v", isr)
	}

	if isrManager.HasQuorum(topicName, partitionID, 2) {
		t.Error("Expected quorum NOT to be met (only 1 in ISR, minISR=2)")
	}
}

func TestISRManager_ReplicaSubset(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}

	hp := &FakeHandlerProvider{}
	tm := topic.NewTopicManager(cfg, hp, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)
	brokerFSM := fsm.NewBrokerFSM(tm, cd)

	// Register 5 brokers
	for i := 1; i <= 5; i++ {
		data, _ := json.Marshal(fsm.BrokerInfo{
			ID:     fmt.Sprintf("node%d", i),
			Addr:   fmt.Sprintf("127.0.0.1:900%d", i),
			Status: "active",
		})
		brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data))})
	}

	// Set partition with only 3 replicas (subset of 5)
	key := "test-topic-0"
	meta := fsm.PartitionMetadata{
		Leader:         "node1",
		Replicas:       []string{"node1", "node3", "node5"},
		ISR:            []string{"node1", "node3", "node5"},
		PartitionCount: 1,
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	metaData, _ := json.Marshal(meta)
	brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("PARTITION:%s:%s", key, metaData))})

	applier := &MockCommandApplier{IsLeaderResult: true, fsm: brokerFSM}
	isrManager := NewISRManager(context.Background(), brokerFSM, "node1", 100*time.Millisecond, applier)

	// Only heartbeat node1 and node3 (node5 is stale)
	isrManager.UpdateHeartbeat("node1")
	isrManager.UpdateHeartbeat("node3")

	isr := isrManager.ComputeISR("test-topic", 0)

	// node5 should be dropped from ISR (no heartbeat), but node2/node4 should NOT appear
	for _, n := range isr {
		if n == "node2" || n == "node4" {
			t.Errorf("Non-replica node %s should not be in ISR", n)
		}
		if n == "node5" {
			t.Errorf("Stale node5 should not be in ISR")
		}
	}

	hasNode1, hasNode3 := false, false
	for _, n := range isr {
		if n == "node1" {
			hasNode1 = true
		}
		if n == "node3" {
			hasNode3 = true
		}
	}
	if !hasNode1 || !hasNode3 {
		t.Errorf("Expected node1 and node3 in ISR, got %v", isr)
	}
}

func TestISRManager_UncleanLeaderElection(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}

	hp := &FakeHandlerProvider{}
	tm := topic.NewTopicManager(cfg, hp, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)
	brokerFSM := fsm.NewBrokerFSM(tm, cd)

	// Register 3 brokers
	for i := 1; i <= 3; i++ {
		data, _ := json.Marshal(fsm.BrokerInfo{
			ID:     fmt.Sprintf("node%d", i),
			Addr:   fmt.Sprintf("127.0.0.1:900%d", i),
			Status: "active",
		})
		brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data))})
	}

	key := "topic-0"
	meta := fsm.PartitionMetadata{
		Leader:         "node1",
		Replicas:       []string{"node1", "node2", "node3"},
		ISR:            []string{"node1"},
		LeaderEpoch:    1,
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	metaData, _ := json.Marshal(meta)
	brokerFSM.Apply(&raft.Log{Data: []byte(fmt.Sprintf("PARTITION:%s:%s", key, metaData))})

	applier := &MockCommandApplier{IsLeaderResult: true, fsm: brokerFSM}
	isrManager := NewISRManager(context.Background(), brokerFSM, "node2", 100*time.Millisecond, applier)

	// Only heartbeat node2 (leader node1 is dead, no heartbeat)
	isrManager.UpdateHeartbeat("node2")

	time.Sleep(150 * time.Millisecond)
	isrManager.CleanStaleHeartbeats()
	isrManager.ComputeISR("topic", 0)

	// A live replica outside ISR must not be promoted without an explicit catch-up.
	updatedMeta := brokerFSM.GetPartitionMetadata(key)
	if updatedMeta == nil {
		t.Fatal("Partition metadata not found after ISR compute")
	}

	if updatedMeta.Leader != "node1" {
		t.Fatalf("unclean leader election changed leader to %s", updatedMeta.Leader)
	}
	if len(updatedMeta.ISR) != 0 {
		t.Fatalf("expected empty ISR while no clean candidate exists, got %v", updatedMeta.ISR)
	}
}
