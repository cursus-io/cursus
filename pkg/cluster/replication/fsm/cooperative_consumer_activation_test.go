package fsm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func registerCooperativeConsumerBroker(t *testing.T, f *BrokerFSM, id, status string, version int) {
	t.Helper()
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(fmt.Sprintf(`REGISTER:{"id":%q,"addr":"localhost:7000","status":%q,"incarnation_id":%q,"lifecycle_protocol":%d,"recovery_protocol":%d}`, id, status, id+"-process", CooperativeConsumerProtocolVersion, version))}))
}

func TestCooperativeConsumerActivationRequiresAllBrokersAndPersists(t *testing.T) {
	f := NewBrokerFSM(nil, nil)
	registerCooperativeConsumerBroker(t, f, "new", "active", 2)
	registerCooperativeConsumerBroker(t, f, "old", "inactive", 0)
	activate := func(voters string) interface{} {
		return f.Apply(&raft.Log{Data: []byte(`COOPERATIVE_CONSUMER_ACTIVATE:{"voters":` + voters + `}`)})
	}
	require.Error(t, resultError(activate(`["new"]`)))
	require.False(t, f.CooperativeConsumerEnabled())
	registerCooperativeConsumerBroker(t, f, "old", "inactive", 2)
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`CONSUMER_HISTORY_ACTIVATE:{"voters":["new"]}`)}))
	require.Error(t, resultError(activate(`["new","missing"]`)))
	require.Error(t, resultError(activate(`["new","new"]`)))
	require.Nil(t, activate(`["new"]`))
	require.Nil(t, activate(`["new"]`))
	require.True(t, f.CooperativeConsumerEnabled())
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	buffer := new(bytes.Buffer)
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: buffer}))
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(buffer.Bytes()))))
	require.True(t, restored.CooperativeConsumerEnabled())
	require.True(t, restored.ConsumerHistoryEnabled(), "both activation barriers survive the combined snapshot")
	require.Error(t, resultError(restored.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"late","incarnation_id":"late-process","lifecycle_protocol":10,"recovery_protocol":0}`)})))
	require.Nil(t, restored.GetBroker("late"))
	var state BrokerFSMState
	require.NoError(t, json.Unmarshal(buffer.Bytes(), &state))
	require.Equal(t, SnapshotVersionCooperativeRuntime, state.Version)
	state.Version = SnapshotVersionCooperative
	wrongVersion, err := json.Marshal(state)
	require.NoError(t, err)
	require.ErrorContains(t, NewBrokerFSM(nil, nil).Restore(io.NopCloser(bytes.NewReader(wrongVersion))), "requires snapshot version 13")
	state.Version = SnapshotVersionCooperativeRuntime
	require.Error(t, resultError(restored.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"old-lifecycle","incarnation_id":"old-process","lifecycle_protocol":10,"recovery_protocol":2}`)})))
	state.Brokers["old"].RecoveryProtocol = 0
	invalid, err := json.Marshal(state)
	require.NoError(t, err)
	require.ErrorContains(t, NewBrokerFSM(nil, nil).Restore(io.NopCloser(bytes.NewReader(invalid))), "complete recovery capability")
}

func TestCooperativeConsumerRejectsHistoryOnlyBroker(t *testing.T) {
	f := NewBrokerFSM(nil, nil)
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`REGISTER:{"id":"history","incarnation_id":"history-process","lifecycle_protocol":10,"recovery_protocol":2}`)}))
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`CONSUMER_HISTORY_ACTIVATE:{"voters":["history"]}`)}))
	require.Error(t, resultError(f.Apply(&raft.Log{Data: []byte(`COOPERATIVE_CONSUMER_ACTIVATE:{"voters":["history"]}`)})))
	require.True(t, f.ConsumerHistoryEnabled())
	require.False(t, f.CooperativeConsumerEnabled())
}

func TestCooperativePartitionGrowthActivationSurvivesLeaderRestore(t *testing.T) {
	f := NewBrokerFSM(nil, nil)
	register := func(f *BrokerFSM, id string, protocol int) interface{} {
		return f.Apply(&raft.Log{Data: []byte(fmt.Sprintf(
			`REGISTER:{"id":%q,"addr":"localhost:7000","status":"active","incarnation_id":%q,"lifecycle_protocol":%d,"recovery_protocol":2}`,
			id, id+"-process", protocol))})
	}
	applyGrowth := func(payload string) error {
		return resultError(f.Apply(&raft.Log{Data: []byte("COOPERATIVE_PARTITION_GROWTH_ACTIVATE:" + payload)}))
	}
	require.Error(t, applyGrowth("{"))
	require.ErrorContains(t, applyGrowth(`{"voters":["leader"]}`), "requires cooperative consumers")
	require.Nil(t, register(f, "leader", CooperativePartitionGrowthProtocolVersion))
	require.Nil(t, register(f, "follower", ConsumerTransactionHistoryProtocolVersion))
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`CONSUMER_HISTORY_ACTIVATE:{"voters":["leader","follower"]}`)}))
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`CONSUMER_TRANSACTION_HISTORY_ACTIVATE:{"voters":["leader","follower"]}`)}))
	require.Nil(t, f.Apply(&raft.Log{Data: []byte(`COOPERATIVE_CONSUMER_ACTIVATE:{"voters":["leader","follower"]}`)}))
	growth := &raft.Log{Data: []byte(`COOPERATIVE_PARTITION_GROWTH_ACTIVATE:{"voters":["leader","follower"]}`)}
	require.Error(t, resultError(f.Apply(growth)))
	require.False(t, f.CooperativePartitionGrowthEnabled())

	require.Nil(t, register(f, "follower", CooperativePartitionGrowthProtocolVersion))
	require.ErrorContains(t, applyGrowth(`{"voters":[]}`), "current voters")
	require.ErrorContains(t, applyGrowth(`{"voters":["leader","missing"]}`), "invalid voter")
	require.ErrorContains(t, applyGrowth(`{"voters":["leader","leader"]}`), "invalid voter")
	require.False(t, f.CooperativePartitionGrowthEnabled())
	definition := topic.DefaultDefinition("orders", nil)
	definition.Policy.Partitioner = topic.PartitionerFixedHashKey
	definition.ReplicationFactor = 1
	payload, err := json.Marshal(TopicCommand{Definition: &definition})
	require.NoError(t, err)
	create := &raft.Log{Data: append([]byte("TOPIC:"), payload...)}
	require.ErrorContains(t, resultError(f.Apply(create)), "requires cluster activation")
	require.Nil(t, f.Apply(growth))
	require.Nil(t, f.Apply(growth))
	require.Nil(t, f.Apply(create))
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	buffer := new(bytes.Buffer)
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: buffer}))
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(buffer.Bytes()))))
	for _, tc := range []struct {
		name, diagnostic string
		corrupt          func(*BrokerFSMState)
	}{
		{"version without activation", "snapshot activation", func(s *BrokerFSMState) { s.CooperativePartitionGrowthActivated = false }},
		{"growth without membership", "requires cooperative consumers", func(s *BrokerFSMState) { s.CooperativeConsumerActivated = false }},
		{"incompatible broker", "complete recovery capability", func(s *BrokerFSMState) { s.Brokers["leader"].LifecycleProtocol = CooperativeConsumerProtocolVersion }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var state BrokerFSMState
			require.NoError(t, json.Unmarshal(buffer.Bytes(), &state))
			tc.corrupt(&state)
			invalid, err := json.Marshal(state)
			require.NoError(t, err)
			candidate := NewBrokerFSM(nil, nil)
			require.ErrorContains(t, candidate.Restore(io.NopCloser(bytes.NewReader(invalid))), tc.diagnostic)
			require.False(t, candidate.CooperativePartitionGrowthEnabled())
		})
	}
	require.True(t, restored.CooperativePartitionGrowthEnabled())
	require.True(t, restored.ConsumerTransactionHistoryEnabled())
	require.ErrorContains(t, resultError(register(restored, "old", ConsumerTransactionHistoryProtocolVersion)), "cooperative_partition_growth_protocol")
	require.Nil(t, register(restored, "follower", CooperativePartitionGrowthProtocolVersion), "current processes must be able to re-register")
}
