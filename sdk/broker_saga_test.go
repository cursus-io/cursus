package sdk

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/stretchr/testify/require"
)

func TestBrokerSagaRetriesCommitOnSameSession(t *testing.T) {
	listener := transactionRetryListener(t)
	commands := make(chan string, 5)
	result := make(chan error, 1)
	go func() {
		result <- serveTransactionRetryScript(listener, []string{
			"OK transactional_id=tx-audit producerId=p-session epoch=7",
			"OK transactional_id=tx-audit state=open",
			"OK offsets=1",
			"",
			"OK transactional_id=tx-audit state=committed",
		}, commands)
	}()
	cfg := NewDefaultConsumerConfig()
	cfg.BrokerAddrs = []string{listener.Addr().String()}
	client, err := NewConsumerClient(cfg)
	require.NoError(t, err)
	saga := &BrokerSagaRuntime{
		config: BrokerSagaRuntimeConfig{ServiceName: "orders-test", SagaType: "orders"},
		client: client,
	}
	require.NoError(t, saga.commitDuplicate(BrokerSagaInput{
		SagaID: "order-1", RunID: "run-1", Topic: "inbox", Group: "workers", Member: "worker-1", Generation: 1,
	}))
	observed := readTransactionRetryCommands(t, commands, 5)
	require.Equal(t, "END_TXN transactional_id=tx-audit producerId=p-session epoch=7 result=commit", observed[3])
	require.Equal(t, observed[3], observed[4])
	require.NoError(t, <-result)
}

func TestBrokerSagaHistoryUsesStableRunSequenceIdentity(t *testing.T) {
	runtime := &BrokerSagaRuntime{
		config: BrokerSagaRuntimeConfig{
			SagaType: "orders", EnvironmentID: "test", ServiceName: "orders", Topics: DefaultBrokerSagaTopics(),
		},
	}
	state := &SagaState{ID: "order-42", Type: "orders", RunID: "de94b8eb-50c4-4a35-b324-59b9318af658"}
	input := BrokerSagaInput{
		SagaID: "order-42", RunID: state.RunID, Topic: "orders.events", Partition: 2, Offset: 9007199254740993,
		Group: "orders-saga", Member: "member-1", Event: EventEnvelope{EventID: "event-order-42", EventType: "OrderCreated", AggregateType: "order", AggregateID: "order-42", AggregateVersion: 7},
	}
	now := time.Date(2026, 9, 26, 1, 0, 0, 0, time.UTC)
	history := runtime.materializeHistory(state, input, []BrokerSagaHistoryDraft{{EventType: SagaHistoryRunStarted}}, now)
	require.Len(t, history, 1)
	require.Equal(t, uint64(1), history[0].Sequence)
	require.Equal(t, brokerSagaUUID("history", "orders", "order-42", state.RunID, "1").String(), history[0].HistoryEventID)
	encoded, err := json.Marshal(history[0])
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, json.Unmarshal(encoded, &record))
	require.Equal(t, "1", record["sequence"])
	require.Equal(t, "9007199254740993", record["source_offset"])
	require.Equal(t, "7", record["aggregate_version"])
}

func TestBrokerSagaHistoryRetainsZeroSourcePosition(t *testing.T) {
	runtime := &BrokerSagaRuntime{config: BrokerSagaRuntimeConfig{SagaType: "orders", EnvironmentID: "test", ServiceName: "orders", Topics: DefaultBrokerSagaTopics()}}
	state := &SagaState{ID: "order-42", Type: "orders", RunID: "de94b8eb-50c4-4a35-b324-59b9318af658"}
	input := BrokerSagaInput{SagaID: state.ID, RunID: state.RunID, Topic: "orders.events", Group: "orders-saga", Member: "member-1", Event: EventEnvelope{EventID: "event-order-42", EventType: "OrderCreated"}}
	history := runtime.materializeHistory(state, input, []BrokerSagaHistoryDraft{{EventType: SagaHistoryRunStarted}}, time.Now().UTC())
	encoded, err := json.Marshal(history[0])
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, json.Unmarshal(encoded, &record))
	require.Equal(t, float64(0), record["source_partition"])
	require.Equal(t, "0", record["source_offset"])
}

func TestBrokerSagaTransactionIDScopesIndependentConsumersAndRuns(t *testing.T) {
	runtime := &BrokerSagaRuntime{config: BrokerSagaRuntimeConfig{SagaType: "orders", ServiceName: "orders"}}
	input := BrokerSagaInput{SagaID: "order-42", RunID: "run-1", Topic: "orders.events", Partition: 0, Offset: 0, Group: "orders-a"}
	first := runtime.transactionID(input, "apply")
	input.Group = "orders-b"
	require.NotEqual(t, first, runtime.transactionID(input, "apply"))
	input.Group = "orders-a"
	input.RunID = "run-2"
	require.NotEqual(t, first, runtime.transactionID(input, "apply"))
}

func TestBrokerSagaTopicsRejectReservedTopics(t *testing.T) {
	config := BrokerSagaRuntimeConfig{
		SagaType: "orders", EnvironmentID: "test", ServiceName: "orders",
		Topics: BrokerSagaTopics{Inbox: "__inbox", State: "saga-state", Commands: "saga-commands", History: "saga-history"},
	}
	require.Error(t, config.validate())
}

func TestBrokerSagaInputRequiresMatchingOwnership(t *testing.T) {
	input := BrokerSagaInput{SagaID: "order", RunID: "run", Topic: "orders", Group: "workers", Partition: 1,
		Event: EventEnvelope{EventID: "created", EventType: "OrderCreated"}}
	require.ErrorContains(t, input.validate(), "metadata is incomplete")
	input.Member = "a"
	require.NoError(t, input.validate())
	token := protocol.CooperativeToken{RegistrationEpoch: 1, Grant: protocol.CooperativeGrant{
		Member: "a", Epoch: 1, Session: 1, Partition: protocol.CooperativePartition{Topic: "orders", Partition: 1, LifecycleEpoch: 1}}}
	input.Ownership = &token
	require.NoError(t, input.validate())
	input.Member = "b"
	require.ErrorContains(t, input.validate(), "ownership does not match")
	input.Member = ""
	input.Partition = 0
	require.ErrorContains(t, input.validate(), "ownership does not match")
	input.Partition = 1
	input.Offset = math.MaxUint64
	require.ErrorContains(t, input.validate(), "metadata is incomplete")
}
