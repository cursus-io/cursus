package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestCooperativeFetchUnavailableCoordinatorIsRetryable(t *testing.T) {
	ch := newCoordinatorRoutingHandler("local", fsm.NewBrokerFSM(nil, nil), nil)
	t.Cleanup(func() { require.NoError(t, ch.Close()) })
	err := ch.validateCooperativeFetch(CommonArgs{TopicName: "orders", GroupName: "workers", Ownership: &protocol.CooperativeToken{RegistrationEpoch: 1}})
	require.Error(t, err)
	parsed, ok := protocol.ParseErrorResponse(err.Error())
	require.True(t, ok)
	require.Equal(t, "coordinator_not_available", parsed.Code)
	require.True(t, parsed.Retryable)
}
func TestCooperativeFetchCacheSeparatesGroups(t *testing.T) {
	args := CommonArgs{GroupName: "a", Ownership: &protocol.CooperativeToken{RegistrationEpoch: 1}}
	first := consumerOffsetCacheKey("orders", args)
	args.GroupName = "b"
	require.NotEqual(t, first, consumerOffsetCacheKey("orders", args))
}

func TestCooperativeOffsetAppendFailureClassification(t *testing.T) {
	for _, response := range []string{
		`ERROR: broker_error offset=131 reason="forward raft apply to leader: leader unknown"`,
		`ERROR: consumer_route_fenced`,
		`ERROR: PARTITION_LEADER_FENCED offset=8 reason="metadata partition leader changed"`,
		`ERROR: insufficient_in_sync_replicas`,
	} {
		parsed, ok := protocol.ParseErrorResponse(formatCoordinatorError(consumerOffsetAppendError(response)))
		require.True(t, ok)
		require.True(t, parsed.Retryable, response)
	}
	for _, response := range []string{`ERROR: invalid_payload`, `ERROR: cooperative_fenced`, `ERROR: internal_topic_write_forbidden`} {
		parsed, ok := protocol.ParseErrorResponse(formatCoordinatorError(consumerOffsetAppendError(response)))
		require.True(t, ok)
		require.False(t, parsed.Retryable, response)
	}
}

func TestCooperativeLifecycleErrorPreservesRetryClassification(t *testing.T) {
	err := fmt.Errorf("persist group lifecycle: %w", consumerOffsetAppendError(`ERROR: broker_error reason="leader unavailable"`))
	parsed, ok := protocol.ParseErrorResponse(formatCoordinatorError(err))
	require.True(t, ok)
	require.True(t, parsed.Retryable)
	require.Equal(t, "coordinator_not_available", parsed.Code)
}

func TestCooperativeDistributedActivationSurvivesLocalFlagDisable(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(fmt.Sprintf(`REGISTER:{"id":"local","incarnation_id":"process","lifecycle_protocol":%d,"recovery_protocol":2}`, fsm.CooperativeConsumerProtocolVersion))}))
	ch := newCoordinatorRoutingHandler("local", state, nil)
	t.Cleanup(func() { require.NoError(t, ch.Close()) })
	ch.Config.ConsumerCooperativeEnabled = true
	require.False(t, ch.cooperativeEnabled(), "local trigger alone cannot activate distributed membership")
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`COOPERATIVE_CONSUMER_ACTIVATE:{"voters":["local"]}`)}))
	ch.Config.ConsumerCooperativeEnabled = false
	require.True(t, ch.cooperativeEnabled(), "durable activation survives local configuration changes")
	require.Contains(t, ch.handleHelp(), "consumer_cooperative_v1")
}

func TestCooperativeTokenlessFetchToleratesMissingFSMBeforeActivation(t *testing.T) {
	ch := newCoordinatorRoutingHandler("local", nil, nil)
	t.Cleanup(func() { require.NoError(t, ch.Close()) })
	require.NoError(t, ch.validateCooperativeFetch(CommonArgs{TopicName: "orders", GroupName: "workers"}))
}

func TestCooperativeHeartbeatWaitsForLocalPartitionGrowth(t *testing.T) {
	cfg := config.DefaultConfig()
	c := coordinator.NewCoordinator(context.Background(), cfg, &coordinatorRoutingTopicHandler{})
	t.Cleanup(c.Stop)
	state := fsm.NewBrokerFSM(nil, c)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(fmt.Sprintf(`REGISTER:{"id":"node-1","addr":"127.0.0.1:7000","status":"active","incarnation_id":"current","lifecycle_protocol":%d,"recovery_protocol":2}`, fsm.CooperativePartitionGrowthProtocolVersion))}))
	installRoutingOffsetsTopology(t, state, "node-1")
	installRoutingTopic(t, state, "orders", "node-1")
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`COOPERATIVE_CONSUMER_ACTIVATE:{"voters":["node-1"]}`)}))
	ch := newCoordinatorRoutingHandler("node-1", state, c)
	t.Cleanup(func() { require.NoError(t, ch.Close()) })
	markCoordinatorRecovered(t, ch, "workers")
	c.SetOffsetRecordWriter(func(coordinator.ConsumerMetadataRecord) error { return nil })
	tm := topic.NewTopicManager(cfg, &testMockHandlerProvider{}, nil)
	ch.TopicManager = tm
	definition, ok := state.GetTopicDefinition("orders")
	require.True(t, ok)
	require.NoError(t, tm.ApplyDefinition(definition))
	args := map[string]string{"topic": "orders", "group": "workers", "member": "a"}
	membership := func(action string) protocol.CooperativeMembership {
		response := ch.handleCooperativeMembership(args, action)
		encoded, found := strings.CutPrefix(response, "OK cooperative=")
		require.True(t, found, response)
		var m protocol.CooperativeMembership
		require.NoError(t, protocol.DecodeCooperative(encoded, &m))
		return m
	}
	first := membership("join")
	require.Len(t, first.Grants, 1)
	args["session"] = fmt.Sprint(first.Session)
	args["registration_epoch"] = fmt.Sprint(first.RegistrationEpoch)
	definition.Partitions = 4
	definition.Revision++
	payload, err := json.Marshal(fsm.TopicCommand{Definition: &definition, Patch: &topic.DefinitionPatch{Partitions: &definition.Partitions}, LeaderID: "node-1"})
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("TOPIC:"), payload...)}))
	require.Equal(t, first.Grants, membership("heartbeat").Grants)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`COOPERATIVE_PARTITION_GROWTH_ACTIVATE:{"voters":["node-1"]}`)}))
	require.Equal(t, first.Grants, membership("heartbeat").Grants)
	require.NoError(t, tm.ApplyDefinition(definition))
	grown := membership("heartbeat")
	require.Len(t, grown.Grants, 4)
	require.Contains(t, grown.Grants, first.Grants[0])
	installRoutingTopic(t, state, "unrelated", "node-1")
	args["topic"] = "unrelated"
	require.Contains(t, ch.handleCooperativeMembership(args, "heartbeat"), "invalid_cooperative_payload")
}
