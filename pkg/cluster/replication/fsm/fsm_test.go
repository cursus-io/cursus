package fsm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

type MockStorageHandler struct {
	types.StorageHandler
	offset uint64
}

func (m *MockStorageHandler) Write(msg types.Message) (uint64, error) {
	m.offset++
	return m.offset, nil
}
func (m *MockStorageHandler) AppendMessage(topic string, partition int, msg *types.Message) (uint64, error) {
	m.offset++
	msg.Offset = m.offset
	return m.offset, nil
}
func (m *MockStorageHandler) AppendMessageSync(topic string, partition int, msg *types.Message) (uint64, error) {
	return m.AppendMessage(topic, partition, msg)
}

func TestPartitionMetadataRequiresAuthoritativeHWMMarker(t *testing.T) {
	var legacy PartitionMetadata
	err := json.Unmarshal([]byte(`{"leader":"broker-1","committed_hwm":0}`), &legacy)
	require.ErrorIs(t, err, ErrUnsupportedRecoveryProtocol)

	currentJSON, err := json.Marshal(PartitionMetadata{
		Leader: "broker-1", PartitionCount: 1, LifecycleEpoch: topic.InitialLifecycleEpoch,
	})
	require.NoError(t, err)
	require.Contains(t, string(currentJSON), `"committed_hwm_version":1`)
	require.Contains(t, string(currentJSON), `"committed_hwm":0`)
	var current PartitionMetadata
	require.NoError(t, json.Unmarshal(currentJSON, &current))
	require.True(t, current.CommittedHWMKnown)
	require.Zero(t, current.CommittedHWM)
}
func (m *MockStorageHandler) AppendMessageWithOffset(topic string, partition int, msg *types.Message) error {
	return nil
}
func (m *MockStorageHandler) ReadMessages(offset uint64, max int) ([]types.Message, error) {
	return nil, nil
}
func (m *MockStorageHandler) GetAbsoluteOffset() uint64 { return m.offset }
func (m *MockStorageHandler) GetFirstOffset() uint64    { return 0 }
func (m *MockStorageHandler) GetFlushedOffset() uint64  { return m.offset }
func (m *MockStorageHandler) GetLatestOffset() uint64   { return m.offset }
func (m *MockStorageHandler) ReserveOffsets(n int) uint64 {
	start := m.offset
	count, ok := util.SafeIntToUint64(n)
	if !ok {
		panic("negative offset reservation")
	}
	m.offset += count
	return start
}
func (m *MockStorageHandler) TruncateTo(uint64) error { return nil }
func (m *MockStorageHandler) Flush()                  {}
func (m *MockStorageHandler) Close() error            { return nil }

type MockHandlerProvider struct{}

func (m *MockHandlerProvider) GetHandler(topic string, partitionID int) (types.StorageHandler, error) {
	return &MockStorageHandler{}, nil
}

func newTestFSM() *BrokerFSM {
	tm := topic.NewTopicManager(config.DefaultConfig(), &MockHandlerProvider{}, nil)
	fsm := NewBrokerFSM(tm, nil)

	if fsm.brokers == nil {
		fsm.brokers = make(map[string]*BrokerInfo)
	}
	if fsm.partitionMetadata == nil {
		fsm.partitionMetadata = make(map[string]*PartitionMetadata)
	}
	if fsm.logs == nil {
		fsm.logs = make(map[uint64]*ReplicationEntry)
	}

	return fsm
}

func testTopicCommand(name string, partitions, replicationFactor int) TopicCommand {
	definition := topic.DefaultDefinition(name, nil)
	definition.Partitions = partitions
	definition.ReplicationFactor = replicationFactor
	return TopicCommand{Definition: &definition}
}

func snapshotTopicDefinition(name string, partitions int) *topic.Definition {
	definition := topic.DefaultDefinition(name, nil)
	definition.Partitions = partitions
	definition.ReplicationFactor = 1
	return &definition
}

func authoritativePartitionMetadata(partitions int) *PartitionMetadata {
	return &PartitionMetadata{
		PartitionCount:    partitions,
		CommittedHWMKnown: true,
		LifecycleEpoch:    topic.InitialLifecycleEpoch,
	}
}

func TestBrokerFSM_Apply_Register(t *testing.T) {
	fsm := newTestFSM()
	brokerInfo := BrokerInfo{ID: "b1", Addr: "127.0.0.1:9092", Status: "active", LastSeen: time.Now()}
	data, _ := json.Marshal(brokerInfo)

	log := &raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: 1}

	result := fsm.Apply(log)
	if result != nil {
		t.Fatalf("Apply failed: %v", result)
	}

	brokers := fsm.GetBrokers()
	if len(brokers) != 1 || brokers[0].ID != "b1" {
		t.Errorf("Broker not registered correctly: %+v", brokers)
	}
}

func TestBrokerFSM_Apply_Register_InvalidPayload(t *testing.T) {
	fsm := newTestFSM()

	log := &raft.Log{
		Data:  []byte("REGISTER:{invalid-json"),
		Index: 1,
	}

	result := fsm.Apply(log)
	if result == nil {
		t.Fatal("expected error result for invalid REGISTER payload")
	}

	if len(fsm.GetBrokers()) != 0 {
		t.Fatal("broker should not be registered on invalid payload")
	}
}

func TestBrokerFSM_Apply_Deregister(t *testing.T) {
	fsm := newTestFSM()
	fsm.brokers["b1"] = &BrokerInfo{ID: "b1"}

	log := &raft.Log{Data: []byte("DEREGISTER:{\"id\":\"b1\"}"), Index: 2}
	fsm.Apply(log)

	if fsm.brokers["b1"].Status != "inactive" {
		t.Error("Broker not marked inactive")
	}
}

func TestBrokerFSM_Apply_Deregister_ReturnsNil(t *testing.T) {
	fsm := newTestFSM()
	fsm.brokers["b1"] = &BrokerInfo{ID: "b1"}

	log := &raft.Log{Data: []byte("DEREGISTER:{\"id\":\"b1\"}"), Index: 2}
	result := fsm.Apply(log)

	if result != nil {
		t.Fatalf("DEREGISTER should return nil, got: %v", result)
	}

	if fsm.brokers["b1"].Status != "inactive" {
		t.Fatal("broker status not inactive")
	}
}

func TestBrokerFSMRegisterAssignsMonotonicIncarnationEpoch(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	if result := state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"first"}`)}); result != nil {
		t.Fatalf("first registration: %v", result)
	}
	first := state.GetBroker("broker-1")
	if first.IncarnationEpoch != 1 {
		t.Fatalf("first epoch=%d, want 1", first.IncarnationEpoch)
	}
	state.Apply(&raft.Log{Index: 2, Data: []byte(`DEREGISTER:{"id":"broker-1"}`)})
	if result := state.Apply(&raft.Log{Index: 3, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"second"}`)}); result != nil {
		t.Fatalf("second registration: %v", result)
	}
	second := state.GetBroker("broker-1")
	if second.IncarnationEpoch != 2 || second.IncarnationID != "second" {
		t.Fatalf("second registration=%+v, want epoch 2/current ID", second)
	}
}

func TestBrokerFSMRegistrationAdvancesEpochAndFencesPreviousIncarnation(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	if result := state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"current"}`)}); result != nil {
		t.Fatalf("current registration: %v", result)
	}
	result := state.Apply(&raft.Log{Index: 2, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"replacement"}`)})
	if result != nil {
		t.Fatalf("new broker incarnation must replace the prior active registration: %v", result)
	}
	broker := state.GetBroker("broker-1")
	if broker.IncarnationID != "replacement" || broker.IncarnationEpoch != 2 || broker.Status != "active" {
		t.Fatalf("new registration was not durably fenced: %+v", broker)
	}
}

func TestBrokerFSMRejectsSupersededIncarnationRegistration(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	for index, incarnationID := range []string{"first", "second"} {
		result := state.Apply(&raft.Log{
			Index: uint64(index + 1),
			Data:  []byte(fmt.Sprintf(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":%q}`, incarnationID)),
		})
		require.Nil(t, result)
	}

	result := state.Apply(&raft.Log{Index: 3, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"first"}`)})
	require.ErrorContains(t, result.(error), "broker_registration_fenced")
	broker := state.GetBroker("broker-1")
	require.Equal(t, "second", broker.IncarnationID)
	require.Equal(t, uint64(2), broker.IncarnationEpoch)
}

func TestBrokerFSMSnapshotPreservesRetiredIncarnations(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	require.Nil(t, state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"first"}`)}))
	require.Nil(t, state.Apply(&raft.Log{Index: 2, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"second"}`)}))

	snapshot, err := state.Snapshot()
	require.NoError(t, err)
	buf := new(bytes.Buffer)
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: buf}))
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))))

	result := restored.Apply(&raft.Log{Index: 3, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"first"}`)})
	require.ErrorContains(t, result.(error), "retired_incarnation")
	require.Equal(t, "second", restored.GetBroker("broker-1").IncarnationID)
}

func TestBrokerFSMDeregisterFencesPreviousIncarnation(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	require.Nil(t, state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"first"}`)}))
	require.Nil(t, state.Apply(&raft.Log{Index: 2, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"second"}`)}))

	result := state.Apply(&raft.Log{Index: 3, Data: []byte(`DEREGISTER:{"id":"broker-1","incarnation_id":"first","incarnation_epoch":1}`)})
	require.ErrorContains(t, result.(error), "broker_deregistration_fenced")
	require.Equal(t, "active", state.GetBroker("broker-1").Status)

	result = state.Apply(&raft.Log{Index: 4, Data: []byte(`DEREGISTER:{"id":"broker-1","incarnation_id":"second","incarnation_epoch":2}`)})
	require.Nil(t, result)
	require.Equal(t, "inactive", state.GetBroker("broker-1").Status)
}

func TestBrokerFSMRejectsLegacyRegistrationAfterIncarnationUpgrade(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	if result := state.Apply(&raft.Log{Index: 1, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active","incarnation_id":"current"}`)}); result != nil {
		t.Fatalf("current registration: %v", result)
	}
	result := state.Apply(&raft.Log{Index: 2, Data: []byte(`REGISTER:{"id":"broker-1","addr":"localhost:9001","status":"active"}`)})
	if result == nil {
		t.Fatal("legacy registration unexpectedly refreshed incarnation-aware broker")
	}
	broker := state.GetBroker("broker-1")
	if broker.IncarnationID != "current" || broker.IncarnationEpoch != 1 || broker.Status != "active" {
		t.Fatalf("active broker was changed by legacy registration: %+v", broker)
	}
}

func TestBrokerFSM_Apply_Partition(t *testing.T) {
	fsm := newTestFSM()
	metadata := PartitionMetadata{
		Leader: "l1", Replicas: []string{"r1"}, LeaderEpoch: 1,
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	data, _ := json.Marshal(metadata)
	key := "t1-0"

	log := &raft.Log{Data: []byte(fmt.Sprintf("PARTITION:%s:%s", key, data)), Index: 4}

	result := fsm.Apply(log)
	if result != nil {
		t.Fatalf("Apply failed: %v", result)
	}

	meta := fsm.GetPartitionMetadata(key)
	if meta == nil || meta.Leader != "l1" {
		t.Errorf("Partition metadata not updated correctly: %+v", meta)
	}
}

func TestBrokerFSM_PartitionCommitIsMonotonicAndEpochFenced(t *testing.T) {
	f := newTestFSM()
	require.NoError(t, f.tm.CreateTopic("orders", 1, false, false))
	metadata := PartitionMetadata{
		Leader:         "node-1",
		LeaderEpoch:    4,
		Replicas:       []string{"node-1", "node-2"},
		ISR:            []string{"node-1", "node-2"},
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	data, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Data: []byte("PARTITION:orders-0:" + string(data))}))

	commit := `{"topic":"orders","partition":0,"leader":"node-1","leader_epoch":4,"lifecycle_epoch":1,"hwm":1}`
	require.Nil(t, f.Apply(&raft.Log{Data: []byte("PARTITION_COMMIT:" + commit)}))
	require.Equal(t, uint64(1), f.GetPartitionMetadata("orders-0").CommittedHWM)

	stale := `{"topic":"orders","partition":0,"leader":"node-1","leader_epoch":3,"lifecycle_epoch":1,"hwm":2}`
	staleResult := f.Apply(&raft.Log{Data: []byte("PARTITION_COMMIT:" + stale)})
	staleErr, ok := staleResult.(error)
	require.True(t, ok)
	require.ErrorIs(t, staleErr, ErrPartitionCommitFenced)
	regression := `{"topic":"orders","partition":0,"leader":"node-1","leader_epoch":4,"lifecycle_epoch":1,"hwm":0}`
	regressionResult := f.Apply(&raft.Log{Data: []byte("PARTITION_COMMIT:" + regression)})
	regressionErr, ok := regressionResult.(error)
	require.True(t, ok)
	require.Error(t, regressionErr)
	require.Equal(t, uint64(1), f.GetPartitionMetadata("orders-0").CommittedHWM)
}

func TestBrokerFSM_SnapshotRestoresAuthoritativeZeroWatermark(t *testing.T) {
	f := newTestFSM()
	registerActiveBroker(t, f, "node-1")
	command, err := json.Marshal(testTopicCommand("orders", 1, 1))
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Data: []byte("TOPIC:" + string(command)), Index: 6}))
	metadata := PartitionMetadata{
		Leader: "node-1", LeaderEpoch: 2, CommittedHWM: 0, CommittedHWMKnown: true,
		PartitionCount: 1, Replicas: []string{"node-1"}, ISR: []string{"node-1"},
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	data, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Data: []byte("PARTITION:orders-0:" + string(data)), Index: 7}))

	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}
	require.NoError(t, snapshot.Persist(sink))

	restored := newTestFSM()
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))))
	restoredMetadata := restored.GetPartitionMetadata("orders-0")
	require.NotNil(t, restoredMetadata)
	require.Equal(t, uint64(0), restoredMetadata.CommittedHWM)
	require.Equal(t, 2, restoredMetadata.LeaderEpoch)
}

func TestBrokerFSM_Apply_UnknownCommand(t *testing.T) {
	fsm := newTestFSM()

	log := &raft.Log{
		Data:  []byte("UNKNOWN:payload"),
		Index: 1,
	}

	result := fsm.Apply(log)
	if result == nil {
		t.Fatal("expected error for unknown command")
	}
}

func TestBrokerFSM_Apply_UpdatesAppliedIndex(t *testing.T) {
	fsm := newTestFSM()

	log1 := &raft.Log{Data: []byte("DEREGISTER:x"), Index: 10}
	log2 := &raft.Log{Data: []byte("DEREGISTER:y"), Index: 11}

	fsm.Apply(log1)
	if fsm.applied != 10 {
		t.Fatalf("applied index not updated, expected 10 got %d", fsm.applied)
	}

	fsm.Apply(log2)
	if fsm.applied != 11 {
		t.Fatalf("applied index not monotonic, expected 11 got %d", fsm.applied)
	}
}

func TestBrokerFSM_Snapshot_Restore(t *testing.T) {
	fsm := newTestFSM()
	fsm.brokers["b1"] = &BrokerInfo{ID: "b1", Addr: "a1"}
	fsm.partitionMetadata["t1-0"] = &PartitionMetadata{
		Leader: "l1", PartitionCount: 1, CommittedHWMKnown: true,
		LifecycleEpoch: topic.InitialLifecycleEpoch,
	}
	fsm.topicState["t1"] = snapshotTopicDefinition("t1", 1)
	fsm.logs[5] = &ReplicationEntry{Topic: "t1"}
	fsm.applied = 5

	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	newFSM := newTestFSM()
	rc := io.NopCloser(bytes.NewReader(buf.Bytes()))

	if err := newFSM.Restore(rc); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	if len(newFSM.brokers) != 1 || newFSM.brokers["b1"].Addr != "a1" {
		t.Errorf("Brokers not restored correctly: %+v", newFSM.brokers)
	}
	if len(newFSM.partitionMetadata) != 1 || newFSM.partitionMetadata["t1-0"].Leader != "l1" {
		t.Errorf("Metadata not restored correctly: %+v", newFSM.partitionMetadata)
	}
	if newFSM.applied != 5 {
		t.Errorf("Applied index not restored correctly: %d", newFSM.applied)
	}
}

func TestBrokerFSM_Snapshot_ClosesSink(t *testing.T) {
	fsm := newTestFSM()
	fsm.brokers["b1"] = &BrokerInfo{ID: "b1"}

	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}

	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	if !sink.closed {
		t.Fatal("snapshot sink was not closed")
	}
}

func TestBrokerFSM_ValidateIdempotency(t *testing.T) {
	fsm := newTestFSM()
	fsm.partitionMetadata["t1-0"] = &PartitionMetadata{PartitionCount: 1, Idempotent: true}

	cmd := &types.MessageCommand{
		Topic:        "t1",
		Partition:    0,
		IsIdempotent: false,
		Messages: []types.Message{
			{ProducerID: "p1", SeqNum: 1, Payload: "m1"},
		},
	}

	if err := fsm.validateMessageCommand(cmd); err != nil {
		t.Errorf("Initial message should be valid via topic policy: %v", err)
	}

	// Error (First must be 1)
	cmd2 := &types.MessageCommand{
		Topic:     "t1",
		Partition: 0,
		Messages: []types.Message{
			{ProducerID: "p2", SeqNum: 2, Payload: "m1"},
		},
	}
	if err := fsm.validateMessageCommand(cmd2); err == nil {
		t.Error("Expected error for first message with SeqNum 2, got nil")
	}

	fsm.updateProducerState("t1", -1, "p1", 0, 1)

	cmd.Partition = 0
	cmd.Messages[0].SeqNum = 2
	if err := fsm.validateMessageCommand(cmd); err != nil {
		t.Errorf("Next message (SeqNum 2) should be valid on partition 0 via global scope: %v", err)
	}
}

func TestBrokerFSM_ProducerEpochFencing(t *testing.T) {
	fsm := newTestFSM()
	fsm.partitionMetadata["t1-0"] = &PartitionMetadata{PartitionCount: 1, Idempotent: true}
	if err := fsm.tm.CreateTopic("t1", 1, true, false); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	cmd := &types.MessageCommand{
		Topic:     "t1",
		Partition: 0,
		Messages:  []types.Message{{ProducerID: "p1", Epoch: 10, SeqNum: 1, Payload: "m1"}},
	}
	if err := fsm.validateMessageCommand(cmd); err != nil {
		t.Fatalf("initial epoch should be valid: %v", err)
	}
	fsm.applyMessageBatch(cmd)

	nextEpoch := &types.MessageCommand{
		Topic:     "t1",
		Partition: 0,
		Messages:  []types.Message{{ProducerID: "p1", Epoch: 11, SeqNum: 1, Payload: "m2"}},
	}
	if err := fsm.validateMessageCommand(nextEpoch); err != nil {
		t.Fatalf("higher epoch should fence previous producer and restart sequence: %v", err)
	}
	fsm.applyMessageBatch(nextEpoch)

	staleEpoch := &types.MessageCommand{
		Topic:     "t1",
		Partition: 0,
		Messages:  []types.Message{{ProducerID: "p1", Epoch: 10, SeqNum: 2, Payload: "stale"}},
	}
	if err := fsm.validateMessageCommand(staleEpoch); err == nil {
		t.Fatal("expected stale producer epoch to be rejected")
	}
}
func TestBrokerFSM_SequenceScope_Partition(t *testing.T) {
	fsm := newTestFSM()
	fsm.partitionMetadata["t1-0"] = &PartitionMetadata{PartitionCount: 2, Idempotent: true}
	fsm.partitionMetadata["t1-1"] = &PartitionMetadata{PartitionCount: 2, Idempotent: true}
	if err := fsm.tm.CreateTopic("t1", 2, true, false); err != nil {
		t.Fatalf("CreateTopic failed: %v", err)
	}

	cmdP0 := &types.MessageCommand{
		Topic:         "t1",
		Partition:     0,
		SequenceScope: "partition",
		Messages:      []types.Message{{ProducerID: "p1", SeqNum: 1, Payload: "m1"}},
	}
	cmdP1 := &types.MessageCommand{
		Topic:         "t1",
		Partition:     1,
		SequenceScope: "partition",
		Messages:      []types.Message{{ProducerID: "p1", SeqNum: 1, Payload: "m1"}},
	}

	if err := fsm.validateMessageCommand(cmdP0); err != nil {
		t.Errorf("Initial P0 should be valid: %v", err)
	}
	if err := fsm.validateMessageCommand(cmdP1); err != nil {
		t.Errorf("Initial P1 should be valid (independent sequence): %v", err)
	}

	fsm.applyMessageBatch(cmdP0)
	fsm.applyMessageBatch(cmdP1)

	cmdP0.Messages[0].SeqNum = 2
	cmdP1.Messages[0].SeqNum = 2
	if err := fsm.validateMessageCommand(cmdP0); err != nil {
		t.Errorf("P0 next message should be valid: %v", err)
	}
	if err := fsm.validateMessageCommand(cmdP1); err != nil {
		t.Errorf("P1 next message should be valid: %v", err)
	}
}

func TestBrokerFSM_TopicCreation_ReplicaSubset(t *testing.T) {
	fsm := newTestFSM()

	// Register 5 active brokers
	for i := 1; i <= 5; i++ {
		data, _ := json.Marshal(BrokerInfo{
			ID:     fmt.Sprintf("broker-%d", i),
			Addr:   fmt.Sprintf("localhost:900%d", i),
			Status: "active",
		})
		fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
	}

	// Create topic with replication_factor=3
	topicCmd := testTopicCommand("test-topic", 6, 3)
	data, _ := json.Marshal(topicCmd)
	result := fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", data)), Index: 10})
	if err, ok := result.(error); ok && err != nil {
		t.Fatalf("Topic creation failed: %v", err)
	}

	// Verify each partition has exactly 3 replicas, not 5
	for i := 0; i < 6; i++ {
		key := fmt.Sprintf("test-topic-%d", i)
		meta := fsm.GetPartitionMetadata(key)
		if meta == nil {
			t.Fatalf("Partition %s metadata not found", key)
		}
		if len(meta.Replicas) != 3 {
			t.Errorf("Partition %s: expected 3 replicas, got %d: %v", key, len(meta.Replicas), meta.Replicas)
		}
		if len(meta.ISR) != 3 {
			t.Errorf("Partition %s: expected 3 ISR members, got %d: %v", key, len(meta.ISR), meta.ISR)
		}

		// Leader must be in replica set
		leaderFound := false
		for _, r := range meta.Replicas {
			if r == meta.Leader {
				leaderFound = true
				break
			}
		}
		if !leaderFound {
			t.Errorf("Partition %s: leader %s not in replicas %v", key, meta.Leader, meta.Replicas)
		}

		// All replicas must be unique
		seen := make(map[string]bool)
		for _, r := range meta.Replicas {
			if seen[r] {
				t.Errorf("Partition %s: duplicate replica %s", key, r)
			}
			seen[r] = true
		}
	}
}

func TestBrokerFSM_TopicCreation_RejectsUnsatisfiedDefaultRF(t *testing.T) {
	fsm := newTestFSM()

	// Register only 2 brokers. The default RF=3 must not be silently weakened.
	for i := 1; i <= 2; i++ {
		data, _ := json.Marshal(BrokerInfo{
			ID:     fmt.Sprintf("broker-%d", i),
			Addr:   fmt.Sprintf("localhost:900%d", i),
			Status: "active",
		})
		fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
	}

	topicCmd := testTopicCommand("capped-rf-topic", 4, 0)
	data, _ := json.Marshal(topicCmd)
	result := fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", data)), Index: 10})
	resultErr, ok := result.(error)
	require.True(t, ok, "expected TOPIC apply error, got %T", result)
	require.ErrorContains(t, resultErr, "replication factor 3 requires 3 active brokers; only 2 available")
	_, found := fsm.GetTopicDefinition("capped-rf-topic")
	require.False(t, found, "rejected topic definition must not be committed")

	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("capped-rf-topic-%d", i)
		require.Nil(t, fsm.GetPartitionMetadata(key), "rejected topic must not create partition metadata")
	}
}

func TestBrokerFSM_TopicCreation_DefaultRF_Satisfied(t *testing.T) {
	fsm := newTestFSM()

	// Register 5 brokers - enough to satisfy the default RF=3 without capping.
	// This proves that the default is actually 3 and not just "all available brokers".
	for i := 1; i <= 5; i++ {
		data, _ := json.Marshal(BrokerInfo{
			ID:     fmt.Sprintf("broker-%d", i),
			Addr:   fmt.Sprintf("localhost:900%d", i),
			Status: "active",
		})
		fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
	}

	topicCmd := testTopicCommand("default-rf-topic", 4, 0)
	data, _ := json.Marshal(topicCmd)
	fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", data)), Index: 10})

	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("default-rf-topic-%d", i)
		meta := fsm.GetPartitionMetadata(key)
		if meta == nil {
			t.Fatalf("Partition %s metadata not found", key)
		}
		if len(meta.Replicas) != 3 {
			t.Errorf("Partition %s: expected 3 replicas (default RF), got %d: %v", key, len(meta.Replicas), meta.Replicas)
		}
		if len(meta.ISR) != 3 {
			t.Errorf("Partition %s: expected 3 ISR members (default RF), got %d: %v", key, len(meta.ISR), meta.ISR)
		}
	}
}

func TestBrokerFSM_TopicCreation_ConsistentHashing_Stability(t *testing.T) {
	// Two FSMs with the same broker set must produce byte-identical assignments.
	// Snapshot the full leader+replica layout from the first trial and compare
	// the second trial against it so replica-level nondeterminism also fails.
	type assignment struct {
		Leader   string
		Replicas []string
	}

	var firstTrial map[string]assignment
	for trial := 0; trial < 2; trial++ {
		fsm := newTestFSM()
		for i := 1; i <= 3; i++ {
			data, _ := json.Marshal(BrokerInfo{
				ID:     fmt.Sprintf("broker-%d", i),
				Addr:   fmt.Sprintf("localhost:900%d", i),
				Status: "active",
			})
			fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
		}

		topicCmd := testTopicCommand("stable-topic", 8, 2)
		data, _ := json.Marshal(topicCmd)
		fsm.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", data)), Index: 10})

		current := make(map[string]assignment, 8)
		leaderCounts := make(map[string]int)
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("stable-topic-%d", i)
			meta := fsm.GetPartitionMetadata(key)
			if meta == nil {
				t.Fatalf("Trial %d: partition %s metadata missing", trial, key)
			}
			replicas := append([]string(nil), meta.Replicas...)
			current[key] = assignment{Leader: meta.Leader, Replicas: replicas}
			leaderCounts[meta.Leader]++
		}

		if len(leaderCounts) < 2 {
			t.Errorf("Trial %d: leaders not distributed, all on same broker: %v", trial, leaderCounts)
		}

		if trial == 0 {
			firstTrial = current
			continue
		}

		// Compare full leader+replica layout against first trial.
		if len(current) != len(firstTrial) {
			t.Fatalf("Trial %d: partition count mismatch (got %d, want %d)", trial, len(current), len(firstTrial))
		}
		for key, got := range current {
			want, ok := firstTrial[key]
			if !ok {
				t.Errorf("Trial %d: partition %s missing from first trial", trial, key)
				continue
			}
			if got.Leader != want.Leader {
				t.Errorf("Trial %d partition %s leader mismatch: got %s, want %s", trial, key, got.Leader, want.Leader)
			}
			if len(got.Replicas) != len(want.Replicas) {
				t.Errorf("Trial %d partition %s replica length mismatch: got %v, want %v", trial, key, got.Replicas, want.Replicas)
				continue
			}
			for j := range got.Replicas {
				if got.Replicas[j] != want.Replicas[j] {
					t.Errorf("Trial %d partition %s replica[%d] mismatch: got %s, want %s", trial, key, j, got.Replicas[j], want.Replicas[j])
				}
			}
		}
	}
}

func TestBrokerFSM_Snapshot_Restore_WithReplicas(t *testing.T) {
	f := newTestFSM()

	// Register brokers
	for i := 1; i <= 3; i++ {
		data, _ := json.Marshal(BrokerInfo{
			ID:     fmt.Sprintf("b%d", i),
			Addr:   fmt.Sprintf("localhost:900%d", i),
			Status: "active",
		})
		f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
	}

	// Create topic with replication_factor=2
	topicCmd := testTopicCommand("snap-topic", 4, 2)
	data, _ := json.Marshal(topicCmd)
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", data)), Index: 10})

	// Capture the pre-snapshot layout so we can compare concrete member IDs after restore.
	type layout struct {
		Leader   string
		Replicas []string
		ISR      []string
	}
	before := make(map[string]layout, 4)
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("snap-topic-%d", i)
		meta := f.GetPartitionMetadata(key)
		if meta == nil {
			t.Fatalf("Partition %s metadata missing before snapshot", key)
		}
		before[key] = layout{
			Leader:   meta.Leader,
			Replicas: append([]string(nil), meta.Replicas...),
			ISR:      append([]string(nil), meta.ISR...),
		}
	}

	// Snapshot
	snapshot, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	// Restore into new FSM
	newFSM := newTestFSM()
	rc := io.NopCloser(bytes.NewReader(buf.Bytes()))
	if err := newFSM.Restore(rc); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	// Verify replica membership is preserved byte-for-byte, not just length.
	for key, want := range before {
		meta := newFSM.GetPartitionMetadata(key)
		if meta == nil {
			t.Fatalf("Partition %s metadata not restored", key)
		}
		if meta.Leader != want.Leader {
			t.Errorf("Partition %s: leader mismatch after restore: got %s, want %s", key, meta.Leader, want.Leader)
		}
		if !equalStringSlice(meta.Replicas, want.Replicas) {
			t.Errorf("Partition %s: replicas mismatch after restore: got %v, want %v", key, meta.Replicas, want.Replicas)
		}
		if !equalStringSlice(meta.ISR, want.ISR) {
			t.Errorf("Partition %s: ISR mismatch after restore: got %v, want %v", key, meta.ISR, want.ISR)
		}
	}
}

func equalStringSlice(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestBrokerFSM_TopicDelete(t *testing.T) {
	f := newTestFSM()

	// Register a broker
	data, _ := json.Marshal(BrokerInfo{ID: "b1", Addr: "localhost:9001", Status: "active"})
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: 1})

	// Create topic
	topicCmd := testTopicCommand("delete-me", 3, 1)
	tdata, _ := json.Marshal(topicCmd)
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata)), Index: 2})

	// Verify created
	keys := f.GetAllPartitionKeys()
	if len(keys) != 3 {
		t.Fatalf("Expected 3 partitions, got %d", len(keys))
	}

	// Delete topic
	deletePayload, _ := json.Marshal(map[string]string{"topic": "delete-me"})
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC_DELETE:%s", deletePayload)), Index: 3})

	keys = f.GetAllPartitionKeys()
	if len(keys) != 0 {
		t.Fatalf("Expected 0 partitions after delete, got %d", len(keys))
	}
}

func TestBrokerFSM_TopicCreation_InvalidPartitionCount(t *testing.T) {
	f := newTestFSM()

	data, _ := json.Marshal(BrokerInfo{ID: "b1", Addr: "localhost:9001", Status: "active"})
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: 1})

	// Zero partitions
	topicCmd := testTopicCommand("bad-topic", 0, 0)
	tdata, _ := json.Marshal(topicCmd)
	result := f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata)), Index: 2})
	if result == nil {
		t.Fatal("Expected error for 0 partitions")
	}

	// Negative partitions
	topicCmd2 := testTopicCommand("bad-topic2", -1, 0)
	tdata2, _ := json.Marshal(topicCmd2)
	result2 := f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata2)), Index: 3})
	if result2 == nil {
		t.Fatal("Expected error for negative partitions")
	}
}

func TestBrokerFSM_TopicCreation_NoBrokers(t *testing.T) {
	f := newTestFSM()

	topicCmd := testTopicCommand("no-broker-topic", 2, 0)
	tdata, _ := json.Marshal(topicCmd)
	result := f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata)), Index: 1})
	if result == nil {
		t.Fatal("Expected error when no brokers available")
	}
}

func TestBrokerFSM_TopicCreation_ExplicitLeader(t *testing.T) {
	f := newTestFSM()

	for i := 1; i <= 3; i++ {
		data, _ := json.Marshal(BrokerInfo{
			ID:     fmt.Sprintf("b%d", i),
			Addr:   fmt.Sprintf("localhost:900%d", i),
			Status: "active",
		})
		f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: uint64(i)})
	}

	topicCmd := testTopicCommand("leader-topic", 2, 2)
	topicCmd.LeaderID = "b2"
	tdata, _ := json.Marshal(topicCmd)
	result := f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata)), Index: 10})
	if err, ok := result.(error); ok && err != nil {
		t.Fatalf("Topic creation with explicit leader failed: %v", err)
	}

	for i := 0; i < 2; i++ {
		key := fmt.Sprintf("leader-topic-%d", i)
		meta := f.GetPartitionMetadata(key)
		if meta == nil {
			t.Fatalf("Partition %s not found", key)
		}
		if meta.Leader != "b2" {
			t.Errorf("Partition %s: expected leader b2, got %s", key, meta.Leader)
		}

		// Explicit leader must appear in both the replica set and the initial ISR,
		// otherwise followers and quorum calculations will ignore the leader.
		leaderInReplicas := false
		for _, r := range meta.Replicas {
			if r == "b2" {
				leaderInReplicas = true
				break
			}
		}
		if !leaderInReplicas {
			t.Errorf("Partition %s: explicit leader b2 missing from replicas %v", key, meta.Replicas)
		}

		leaderInISR := false
		for _, r := range meta.ISR {
			if r == "b2" {
				leaderInISR = true
				break
			}
		}
		if !leaderInISR {
			t.Errorf("Partition %s: explicit leader b2 missing from ISR %v", key, meta.ISR)
		}
	}
}

func TestBrokerFSM_TopicCreation_ExplicitLeader_NotInBrokers(t *testing.T) {
	f := newTestFSM()

	data, _ := json.Marshal(BrokerInfo{ID: "b1", Addr: "localhost:9001", Status: "active"})
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: 1})

	topicCmd := testTopicCommand("bad-leader", 1, 0)
	topicCmd.LeaderID = "nonexistent"
	tdata, _ := json.Marshal(topicCmd)
	result := f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("TOPIC:%s", tdata)), Index: 2})
	if result == nil {
		t.Fatal("Expected error for non-existent explicit leader")
	}
}

func TestBrokerFSM_GetBroker(t *testing.T) {
	f := newTestFSM()

	// Get non-existent broker
	if b := f.GetBroker("nonexistent"); b != nil {
		t.Fatal("Expected nil for non-existent broker")
	}

	// Register and get
	data, _ := json.Marshal(BrokerInfo{ID: "b1", Addr: "localhost:9001", Status: "active"})
	f.Apply(&raft.Log{Data: []byte(fmt.Sprintf("REGISTER:%s", data)), Index: 1})

	b := f.GetBroker("b1")
	if b == nil {
		t.Fatal("Expected broker b1")
	}
	if b.Addr != "localhost:9001" {
		t.Errorf("Expected addr localhost:9001, got %s", b.Addr)
	}
}

func TestBrokerFSM_Notifier(t *testing.T) {
	f := newTestFSM()

	ch := f.RegisterNotifier("req-1")
	defer f.UnregisterNotifier("req-1")

	// Simulate Apply with req_id
	payload := `REGISTER:{"id":"b1","addr":"localhost:9001","status":"active","last_seen":"2026-01-01T00:00:00Z","req_id":"req-1"}`
	f.Apply(&raft.Log{Data: []byte(payload), Index: 1})

	// Apply's notify path is synchronous, but guard with a short timeout to
	// fail loudly if the req_id dispatch ever regresses instead of silently
	// treating the missed notification as success.
	select {
	case res := <-ch:
		if err, ok := res.(error); ok && err != nil {
			t.Fatalf("Notifier reported error: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Notifier did not receive event for req-1 within timeout")
	}
}

type MockSnapshotSink struct {
	io.Writer
	closed bool
}

func (m *MockSnapshotSink) ID() string    { return "" }
func (m *MockSnapshotSink) Close() error  { m.closed = true; return nil }
func (m *MockSnapshotSink) Cancel() error { return nil }

func TestBrokerFSM_Snapshot_Restore_GroupState(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}
	tm := topic.NewTopicManager(cfg, &MockHandlerProvider{}, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)

	f := NewBrokerFSM(tm, cd)

	_ = cd.RegisterGroup("test-topic", "test-group", 4)
	_, _ = cd.AddConsumer("test-group", "member-1")
	_ = cd.CommitOffset("test-group", "test-topic", 0, 42)
	_ = cd.CommitOffset("test-group", "test-topic", 1, 100)

	snapshot, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	newTm := topic.NewTopicManager(cfg, &MockHandlerProvider{}, nil)
	newCd := coordinator.NewCoordinator(context.Background(), cfg, newTm)
	newFSM := NewBrokerFSM(newTm, newCd)
	rc := io.NopCloser(bytes.NewReader(buf.Bytes()))

	if err := newFSM.Restore(rc); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	offset, found := newCd.GetOffset("test-group", "test-topic", 0)
	if !found || offset != 42 {
		t.Errorf("Expected offset 42 for partition 0, got %d (found=%v)", offset, found)
	}

	offset2, found2 := newCd.GetOffset("test-group", "test-topic", 1)
	if !found2 || offset2 != 100 {
		t.Errorf("Expected offset 100 for partition 1, got %d (found=%v)", offset2, found2)
	}

	group := newCd.GetGroup("test-group")
	if group == nil {
		t.Fatal("Group 'test-group' not found after restore")
	}
	if group.Generation != cd.GetGeneration("test-group") {
		t.Errorf("Generation mismatch: expected %d, got %d", cd.GetGeneration("test-group"), group.Generation)
	}
}

func TestBrokerFSM_Snapshot_Restore_TransactionState(t *testing.T) {
	cfg := &config.Config{LogDir: t.TempDir()}
	tm := topic.NewTopicManager(cfg, &MockHandlerProvider{}, nil)
	txnManager := transaction.NewManager()
	f := NewBrokerFSM(tm, nil)
	f.SetTransactionManager(txnManager)

	producerID, epoch, initErr := txnManager.InitProducer("tx-restore")
	if initErr != nil {
		t.Fatalf("init producer failed: %v", initErr)
	}
	if err := txnManager.Begin("tx-restore", producerID, epoch); err != nil {
		t.Fatalf("begin failed: %v", err)
	}
	if err := txnManager.AddOffsets("tx-restore", producerID, epoch, []transaction.OffsetOperation{{Topic: "orders", Group: "workers", Member: "member-1", Generation: 3, Partition: 0, Offset: 12}}); err != nil {
		t.Fatalf("add offsets failed: %v", err)
	}

	snapshot, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	buf := new(bytes.Buffer)
	sink := &MockSnapshotSink{Writer: buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	restoredTxnManager := transaction.NewManager()
	newFSM := NewBrokerFSM(tm, nil)
	newFSM.SetTransactionManager(restoredTxnManager)
	if err := newFSM.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}

	if newFSM.GetTransactionManager() != restoredTxnManager {
		t.Fatal("restore replaced the attached transaction manager")
	}
	tx, err := newFSM.GetTransactionManager().Status("tx-restore")
	if err != nil {
		t.Fatalf("restored transaction missing: %v", err)
	}
	if tx.Producer != producerID || tx.Epoch != epoch || len(tx.Offsets) != 1 || tx.Offsets[0].Offset != 12 {
		t.Fatalf("unexpected restored transaction: %+v", tx)
	}
}
func TestBrokerFSM_RestoreDefersTransactionStateUntilManagerAttached(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	hp := &MockHandlerProvider{}
	tm := topic.NewTopicManager(cfg, hp, nil)
	manager := transaction.NewManager()
	f := NewBrokerFSM(tm, nil)
	f.SetTransactionManager(manager)
	producerID, epoch, initErr := manager.InitProducer("tx-deferred")
	if initErr != nil {
		t.Fatalf("init producer failed: %v", initErr)
	}
	if err := manager.Begin("tx-deferred", producerID, epoch); err != nil {
		t.Fatalf("begin failed: %v", err)
	}
	if _, err := manager.PrepareCommit("tx-deferred", producerID, epoch); err != nil {
		t.Fatalf("prepare failed: %v", err)
	}

	snapshot, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	buf := &bytes.Buffer{}
	sink := &MockSnapshotSink{Writer: buf}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist failed: %v", err)
	}

	restored := NewBrokerFSM(tm, nil)
	if err := restored.Restore(io.NopCloser(bytes.NewReader(buf.Bytes()))); err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if restored.GetTransactionManager() != nil {
		t.Fatal("deferred restore must not create an unconfigured transaction manager")
	}
	restoredManager := transaction.NewManager()
	restored.SetTransactionManager(restoredManager)
	if restored.GetTransactionManager() != restoredManager {
		t.Fatal("handler must observe the manager containing deferred recovered state")
	}
	tx, err := restored.GetTransactionManager().Status("tx-deferred")
	if err != nil {
		t.Fatalf("restored transaction missing: %v", err)
	}
	if tx.State != transaction.StateCommitting || tx.Epoch != epoch {
		t.Fatalf("unexpected restored transaction: %+v", tx)
	}
}
func TestBrokerFSMOffsetSyncRejectsStaleGeneration(t *testing.T) {
	cfg := config.DefaultConfig()
	tm := topic.NewTopicManager(cfg, &MockHandlerProvider{}, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)
	if err := cd.RegisterGroup("events", "workers", 2); err != nil {
		t.Fatalf("register group: %v", err)
	}
	if _, err := cd.AddConsumer("workers", "member-1"); err != nil {
		t.Fatalf("add member: %v", err)
	}
	f := NewBrokerFSM(tm, cd)
	unfenced := &raft.Log{Data: []byte(`OFFSET_SYNC:{"group":"workers","topic":"events","partition":0,"offset":4}`)}
	result := f.Apply(unfenced)
	applyErr, ok := result.(error)
	if !ok || applyErr.Error() != "OFFSET_SYNC requires group, topic, member, and generation" {
		t.Fatalf("expected missing ownership fence rejection, got %T %v", result, result)
	}

	valid := &raft.Log{Data: []byte(`OFFSET_SYNC:{"group":"workers","topic":"events","member":"member-1","generation":1,"partition":0,"offset":5}`)}
	if result := f.Apply(valid); result != nil {
		t.Fatalf("valid fenced offset apply failed: %v", result)
	}

	if _, err := cd.AddConsumer("workers", "member-2"); err != nil {
		t.Fatalf("add second member: %v", err)
	}
	stale := &raft.Log{Data: []byte(`OFFSET_SYNC:{"group":"workers","topic":"events","member":"member-1","generation":1,"partition":0,"offset":6}`)}
	result = f.Apply(stale)
	err, ok := result.(error)
	if !ok {
		t.Fatalf("expected stale generation error, got %T %v", result, result)
	}
	if got, want := err.Error(), "ERROR: GEN_MISMATCH current=2 requested=1 group=workers member=member-1"; got != want {
		t.Fatalf("unexpected stale generation error: got %q want %q", got, want)
	}

	offset, found := cd.GetOffset("workers", "events", 0)
	if !found || offset != 5 {
		t.Fatalf("stale replicated commit changed offset: found=%v offset=%d", found, offset)
	}
}

func TestBrokerFSMGroupExpirationIsGenerationFenced(t *testing.T) {
	cfg := config.DefaultConfig()
	tm := topic.NewTopicManager(cfg, &MockHandlerProvider{}, nil)
	cd := coordinator.NewCoordinator(context.Background(), cfg, tm)
	if err := cd.RegisterGroup("events", "workers", 2); err != nil {
		t.Fatalf("register group: %v", err)
	}
	if _, err := cd.AddConsumer("workers", "member-1"); err != nil {
		t.Fatalf("add first member: %v", err)
	}
	if _, err := cd.AddConsumer("workers", "member-2"); err != nil {
		t.Fatalf("add second member: %v", err)
	}
	f := NewBrokerFSM(tm, cd)

	expire := &raft.Log{Data: []byte(`GROUP_SYNC:{"type":"EXPIRE","group":"workers","generation":2,"members":["member-1"]}`)}
	if result := f.Apply(expire); result != nil {
		t.Fatalf("group expiration failed: %v", result)
	}
	status, err := cd.GetGroupStatus("workers")
	if err != nil {
		t.Fatalf("group status: %v", err)
	}
	if status.Generation != 3 || status.MemberCount != 1 {
		t.Fatalf("unexpected status after expiration: generation=%d members=%d", status.Generation, status.MemberCount)
	}

	result := f.Apply(expire)
	applyErr, ok := result.(error)
	if !ok {
		t.Fatalf("expected retry to be generation fenced, got %T %v", result, result)
	}
	if got, want := applyErr.Error(), "ERROR: GEN_MISMATCH current=3 requested=2 group=workers"; got != want {
		t.Fatalf("unexpected expiration retry error: got %q want %q", got, want)
	}
	status, err = cd.GetGroupStatus("workers")
	if err != nil {
		t.Fatalf("group status after retry: %v", err)
	}
	if status.Generation != 3 || status.MemberCount != 1 {
		t.Fatalf("expiration retry changed state: generation=%d members=%d", status.Generation, status.MemberCount)
	}
}

func TestISRRevisionDistinguishesRejoinedMembership(t *testing.T) {
	state := NewBrokerFSM(nil, nil)
	metadata := PartitionMetadata{
		Leader: "leader", LeaderEpoch: 1, LifecycleEpoch: 1,
		Replicas: []string{"leader", "follower"}, ISR: []string{"leader", "follower"},
	}
	apply := func(index uint64, isr []string) *PartitionMetadata {
		t.Helper()
		metadata.ISR = isr
		payload, err := json.Marshal(metadata)
		require.NoError(t, err)
		log := &raft.Log{Index: index, Data: append([]byte("PARTITION:orders-0:"), payload...)}
		require.Nil(t, state.Apply(log))
		return state.GetPartitionMetadata("orders-0")
	}
	initial := apply(1, []string{"leader", "follower"})
	removed := apply(2, []string{"leader"})
	rejoined := apply(3, []string{"leader", "follower"})
	require.Equal(t, initial.ISR, rejoined.ISR)
	require.Equal(t, initial.ISRRevision+1, removed.ISRRevision)
	require.Equal(t, removed.ISRRevision+1, rejoined.ISRRevision)
	require.Equal(t, rejoined.ISRRevision, apply(4, []string{"follower", "leader"}).ISRRevision)

	payload, err := json.Marshal(rejoined)
	require.NoError(t, err)
	var restored PartitionMetadata
	require.NoError(t, json.Unmarshal(payload, &restored))
	require.Equal(t, rejoined.ISRRevision, restored.ISRRevision)

	register := func(index uint64, incarnation string) {
		t.Helper()
		payload, err := json.Marshal(BrokerInfo{
			ID: "follower", Addr: "localhost:9001", Status: "active", IncarnationID: incarnation,
		})
		require.NoError(t, err)
		log := &raft.Log{Index: index, Data: append([]byte("REGISTER:"), payload...)}
		require.Nil(t, state.Apply(log))
	}
	register(5, "before")
	register(6, "before")
	require.Equal(t, rejoined.ISRRevision, state.GetPartitionMetadata("orders-0").ISRRevision)
	register(7, "after")
	require.Equal(t, rejoined.ISRRevision+1, state.GetPartitionMetadata("orders-0").ISRRevision)
}
