package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/sdk"
	"github.com/cursus-io/cursus/util"
	"github.com/stretchr/testify/require"
)

func TestBrokerSagaPartitionedWirePreservesRunOrderOnRetry(t *testing.T) {
	cfg, coordinator, topics := cooperativeWireFixture(t, false)
	client, err := sdk.NewConsumerClient(cfg)
	require.NoError(t, err)
	catalog := sdk.BrokerSagaTopics{Inbox: "saga-inbox", State: "saga-state", Commands: "saga-commands", History: "saga-history"}
	require.NoError(t, topics.CreateTopic(catalog.Inbox, 1, false, false))
	require.NoError(t, topics.CreateTopic(catalog.State, 1, true, true))
	const partitions = 4
	for _, name := range []string{catalog.Commands, catalog.History} {
		require.NoError(t, topics.CreateTopic(name, partitions, true, false))
	}
	require.NoError(t, coordinator.RegisterGroup(catalog.Inbox, "saga-worker", 1))
	_, err = coordinator.AddConsumer("saga-worker", "member")
	require.NoError(t, err)
	for _, payload := range []string{"opened", "closed"} {
		require.NoError(t, topics.PublishWithAck(catalog.Inbox, &types.Message{Payload: payload}))
	}

	store := sdk.NewEventStore(cfg.BrokerAddrs[0], catalog.State, "saga-wire-test")
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	saga, err := sdk.NewBrokerSagaRuntime(sdk.BrokerSagaRuntimeConfig{
		SagaType: "orders", EnvironmentID: "test", ServiceName: "saga-test", Topics: catalog,
	}, client, store)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	input := sdk.BrokerSagaInput{
		SagaID: "order-1", RunID: "run-1", Topic: catalog.Inbox, Group: "saga-worker", Member: "member",
		Generation: coordinator.GetGeneration("saga-worker"),
		Event:      sdk.EventEnvelope{EventID: "order-opened", EventType: "order.opened"},
	}
	require.NoError(t, saga.Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return []sdk.Command{{Type: "reserve"}, {Type: "notify"}}, nil, nil
	}))
	input.Offset++
	input.Event = sdk.EventEnvelope{EventID: "order-closed", EventType: "order.closed"}
	transient := errors.New("dependency temporarily unavailable")
	require.ErrorIs(t, saga.Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return nil, nil, transient
	}), transient)
	offset, found := coordinator.GetOffset(input.Group, input.Topic, input.Partition)
	require.True(t, found)
	require.EqualValues(t, 1, offset, "failure history must not acknowledge the input")
	require.NoError(t, saga.Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return nil, []sdk.BrokerSagaHistoryDraft{{EventType: sdk.SagaHistoryRunCompleted}}, nil
	}))
	offset, found = coordinator.GetOffset(input.Group, input.Topic, input.Partition)
	require.True(t, found)
	require.EqualValues(t, 2, offset)

	admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: cfg.BrokerAddrs, RequestTimeoutMS: 1000})
	require.NoError(t, err)
	runKey := saga.StreamKey(input.SagaID, input.RunID)
	targetPartition := int(util.GenerateID(runKey) % partitions)
	for name, count := range map[string]int{catalog.Commands: 2, catalog.History: 5} {
		for partition := range partitions {
			result, err := admin.BrowseMessages(ctx, sdk.BrowseRequest{
				Topic: name, Partition: partition, MaxRecords: 10, MaxBytes: 65536,
			})
			require.NoError(t, err)
			if partition != targetPartition {
				require.Empty(t, result.Messages)
				continue
			}
			require.Len(t, result.Messages, count)
			for index, message := range result.Messages {
				require.Equal(t, runKey, message.Key)
				if name == catalog.History {
					var event sdk.SagaHistoryEvent
					require.NoError(t, json.Unmarshal([]byte(message.Payload), &event))
					require.EqualValues(t, index+1, event.Sequence)
				}
			}
		}
	}
}

func TestBrokerSagaPartitionedWireAbortsRejectedOutputs(t *testing.T) {
	for _, test := range []struct {
		name           string
		missingTopic   string
		advanceStream  bool
		handlerFails   bool
		wantWriteError string
	}{
		{name: "command topic missing", missingTopic: "commands", wantWriteError: "publish broker saga command"},
		{name: "history topic missing", missingTopic: "history", wantWriteError: "publish broker saga history"},
		{name: "failure history topic missing", missingTopic: "history", handlerFails: true},
		{name: "transition loses stream race", advanceStream: true, wantWriteError: "append broker saga state"},
		{name: "failure record loses stream race", advanceStream: true, handlerFails: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg, coordinator, topics := cooperativeWireFixture(t, false)
			client, err := sdk.NewConsumerClient(cfg)
			require.NoError(t, err)
			catalog := sdk.BrokerSagaTopics{Inbox: "saga-inbox", State: "saga-state", Commands: "saga-commands", History: "saga-history"}
			const partitions = 4
			require.NoError(t, topics.CreateTopic(catalog.Inbox, 1, false, false))
			require.NoError(t, topics.CreateTopic(catalog.State, 1, true, true))
			require.NoError(t, topics.CreateTopic(catalog.Commands, partitions, true, false))
			require.NoError(t, topics.CreateTopic(catalog.History, partitions, true, false))
			require.NoError(t, coordinator.RegisterGroup(catalog.Inbox, "saga-worker", 1))
			_, err = coordinator.AddConsumer("saga-worker", "member")
			require.NoError(t, err)
			for _, payload := range []string{"opened", "closed"} {
				require.NoError(t, topics.PublishWithAck(catalog.Inbox, &types.Message{Payload: payload}))
			}

			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			store := sdk.NewEventStore(cfg.BrokerAddrs[0], catalog.State, "saga-wire-test")
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			runtimeConfig := sdk.BrokerSagaRuntimeConfig{
				SagaType: "orders", EnvironmentID: "test", ServiceName: "saga-test", Topics: catalog,
			}
			saga, err := sdk.NewBrokerSagaRuntime(runtimeConfig, client, store)
			require.NoError(t, err)
			input := sdk.BrokerSagaInput{
				SagaID: "order-1", RunID: "run-1", Topic: catalog.Inbox, Group: "saga-worker", Member: "member",
				Generation: coordinator.GetGeneration("saga-worker"),
				Event:      sdk.EventEnvelope{EventID: "order-opened", EventType: "order.opened"},
			}
			require.NoError(t, saga.Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
				return nil, nil, nil
			}))
			runKey := saga.StreamKey(input.SagaID, input.RunID)
			before, err := store.ReadStreamContext(ctx, runKey)
			require.NoError(t, err)
			require.Len(t, before.Events, 1)

			switch test.missingTopic {
			case "commands":
				runtimeConfig.Topics.Commands = "missing-commands"
			case "history":
				runtimeConfig.Topics.History = "missing-history"
			}
			attempt, err := sdk.NewBrokerSagaRuntime(runtimeConfig, client, store)
			require.NoError(t, err)
			input.Offset++
			input.Event = sdk.EventEnvelope{EventID: "order-closed", EventType: "order.closed"}
			dependencyErr := errors.New("dependency temporarily unavailable")
			expectedVersion := uint64(1)
			err = attempt.Handle(ctx, input, func(ctx context.Context, state *sdk.SagaState, _ sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
				if test.advanceStream {
					var concurrentState sdk.BrokerSagaStateRecord
					require.NoError(t, json.Unmarshal([]byte(before.Events[0].Payload), &concurrentState))
					concurrentState.State.Version++
					concurrentState.State.Step = "other writer"
					payload, err := json.Marshal(concurrentState)
					require.NoError(t, err)
					result, err := store.AppendContext(ctx, runKey, 1, &sdk.Event{Type: "saga.state.transitioned", Payload: string(payload)})
					require.NoError(t, err)
					expectedVersion = result.Version
				}
				state.Step = "rejected writer"
				if test.handlerFails {
					return nil, nil, dependencyErr
				}
				return []sdk.Command{{Type: "reserve"}}, nil, nil
			})
			if test.handlerFails {
				require.ErrorIs(t, err, dependencyErr)
			} else {
				require.ErrorContains(t, err, test.wantWriteError)
				if test.advanceStream {
					require.ErrorContains(t, err, "stream_version_conflict")
				} else {
					require.ErrorIs(t, err, sdk.ErrTopicNotFound)
				}
			}
			offset, found := coordinator.GetOffset(input.Group, input.Topic, input.Partition)
			require.True(t, found)
			require.EqualValues(t, 1, offset, "a rejected output must not acknowledge its inbox event")

			after, err := store.ReadStreamContext(ctx, runKey)
			require.NoError(t, err)
			require.Len(t, after.Events, int(expectedVersion))
			last := after.Events[len(after.Events)-1]
			require.Equal(t, expectedVersion, last.Version)
			var state sdk.BrokerSagaStateRecord
			require.NoError(t, json.Unmarshal([]byte(last.Payload), &state))
			require.Equal(t, []string{"order-opened"}, state.ProcessedEventIDs)
			require.Zero(t, state.State.RetryCount)
			if test.advanceStream {
				require.Equal(t, "other writer", state.State.Step)
			} else {
				require.Equal(t, before.Events[0], last)
			}

			admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: cfg.BrokerAddrs, RequestTimeoutMS: 1000})
			require.NoError(t, err)
			historyCount := 0
			for partition := range partitions {
				for _, name := range []string{catalog.Commands, catalog.History} {
					result, err := admin.BrowseMessages(ctx, sdk.BrowseRequest{Topic: name, Partition: partition, MaxRecords: 10, MaxBytes: 65536})
					require.NoError(t, err)
					if name == catalog.Commands {
						require.Empty(t, result.Messages, "aborted commands must stay invisible")
					} else {
						historyCount += len(result.Messages)
					}
				}
			}
			require.Equal(t, 1, historyCount, "only the initial transition may remain visible")
		})
	}
}
