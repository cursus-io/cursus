package server

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	coord "github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/sdk"
	"github.com/cursus-io/cursus/util"
	"github.com/stretchr/testify/require"
)

func TestEventStoreAtomicBatchThroughWire(t *testing.T) {
	cfg, _, topics := cooperativeWireFixture(t, false)
	require.NoError(t, topics.CreateTopic("events", 1, true, true))
	store := sdk.NewEventStore(cfg.BrokerAddrs[0], "events", "batch-test")
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	events := []sdk.Event{{Type: "open", Payload: "first"}, {Type: "close", Payload: "second"}}
	require.NoError(t, store.AppendBatch("order-1", 0, events))
	stream, err := store.ReadStream("order-1")
	require.NoError(t, err)
	require.Len(t, stream.Events, 2)
	require.EqualValues(t, 1, stream.Events[0].Version)
	require.EqualValues(t, 2, stream.Events[1].Version)

	events[1].Payload = ""
	require.Error(t, store.AppendBatch("order-1", 2, events))
	stream, err = store.ReadStream("order-1")
	require.NoError(t, err)
	require.Len(t, stream.Events, 2, "the first staged event must be invisible after abort")
}

func TestBrokerSagaDeadlineAfterWorkerRestart(t *testing.T) {
	cfg, coordinator, topics := cooperativeWireFixture(t, false)
	client, err := sdk.NewConsumerClient(cfg)
	require.NoError(t, err)
	catalog := sdk.BrokerSagaTopics{Inbox: "saga-inbox", State: "saga-state", Commands: "saga-commands", History: "saga-history"}
	require.NoError(t, topics.CreateTopic(catalog.Inbox, 1, false, false))
	require.NoError(t, topics.CreateTopic(catalog.State, 1, true, true))
	require.NoError(t, topics.CreateTopic(catalog.Commands, 1, true, false))
	require.NoError(t, topics.CreateTopic(catalog.History, 1, true, false))
	require.NoError(t, coordinator.RegisterGroup(catalog.Inbox, "saga-worker", 1))
	_, err = coordinator.AddConsumer("saga-worker", "member")
	require.NoError(t, err)
	require.NoError(t, topics.PublishWithAck(catalog.Inbox, &types.Message{Payload: "opened"}))

	runtimeConfig := sdk.BrokerSagaRuntimeConfig{SagaType: "orders", EnvironmentID: "test", ServiceName: "worker", Topics: catalog}
	newWorker := func() *sdk.BrokerSagaRuntime {
		store := sdk.NewEventStore(cfg.BrokerAddrs[0], catalog.State, "saga-wire-test")
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		runtime, err := sdk.NewBrokerSagaRuntime(runtimeConfig, client, store)
		require.NoError(t, err)
		return runtime
	}
	ctx := context.Background()
	input := sdk.BrokerSagaInput{
		SagaID: "order-1", RunID: "run-1", Topic: catalog.Inbox, Group: "saga-worker", Member: "member",
		Generation: coordinator.GetGeneration("saga-worker"),
		Event:      sdk.EventEnvelope{EventID: "order-opened", EventType: "order.opened"},
	}
	require.NoError(t, newWorker().Handle(ctx, input, func(_ context.Context, state *sdk.SagaState, _ sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return nil, nil, state.ScheduleCompensationRetry("refund-retry", time.Now().Add(-time.Second),
			sdk.Command{Type: "refund", ID: "stable-refund-command", EffectID: "refund"})
	}))

	var due []sdk.EventEnvelope
	publish := func(_ context.Context, key string, event sdk.EventEnvelope) error {
		due = append(due, event)
		data, err := json.Marshal(event)
		if err != nil {
			return err
		}
		return topics.PublishWithAck(catalog.Inbox, &types.Message{Key: key, Payload: string(data)})
	}
	for i := 0; i < 2; i++ {
		count, err := newWorker().DispatchDueDeadlines(ctx, input.SagaID, input.RunID, publish)
		require.NoError(t, err)
		require.Equal(t, 1, count)
	}
	require.Equal(t, due[0].EventID, due[1].EventID)
	input.Offset, input.Event = 1, due[0]
	require.NoError(t, newWorker().Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return nil, nil, nil
	}))
	input.Offset, input.Event = 2, due[1]
	require.NoError(t, newWorker().Handle(ctx, input, func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		t.Fatal("redelivery must not enqueue compensation again")
		return nil, nil, nil
	}))
	count, err := newWorker().DispatchDueDeadlines(ctx, input.SagaID, input.RunID, publish)
	require.NoError(t, err)
	require.Zero(t, count)
	require.Len(t, due, 2)

	admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: cfg.BrokerAddrs, RequestTimeoutMS: 1000})
	require.NoError(t, err)
	result, err := admin.BrowseMessages(ctx, sdk.BrowseRequest{Topic: catalog.Commands, Partition: 0, MaxRecords: 10, MaxBytes: 65536})
	require.NoError(t, err)
	require.Len(t, result.Messages, 1)
	var command sdk.BrokerSagaCommandEnvelope
	require.NoError(t, json.Unmarshal([]byte(result.Messages[0].Payload), &command))
	require.Equal(t, "stable-refund-command", command.CommandID)
}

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

func TestBrokerSagaPartitionedWireFencesCooperativeInboxOwnership(t *testing.T) {
	cfg, coordinator, topics := cooperativeWireFixture(t, true)
	client, err := sdk.NewConsumerClient(cfg)
	require.NoError(t, err)
	admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: cfg.BrokerAddrs, RequestTimeoutMS: 1000})
	require.NoError(t, err)
	catalog := sdk.BrokerSagaTopics{Inbox: "saga-inbox", State: "saga-state", Commands: "saga-commands", History: "saga-history"}
	require.NoError(t, topics.CreateTopic(catalog.Inbox, 1, false, false))
	require.NoError(t, topics.CreateTopic(catalog.State, 1, true, true))
	partitions, fixed, hashing := 4, "fixed_hash_key", "hash_key"
	for _, name := range []string{catalog.Commands, catalog.History} {
		require.NoError(t, topics.CreateTopic(name, partitions, true, false))
		definition, err := admin.CreateTopic(name, sdk.TopicDefinitionPatch{Partitioner: &fixed})
		require.NoError(t, err)
		require.Equal(t, fixed, definition.Partitioner)
		larger := 8
		_, err = admin.CreateTopic(name, sdk.TopicDefinitionPatch{Partitions: &larger})
		require.ErrorContains(t, err, "fixed hash routing")
		_, err = admin.CreateTopic(name, sdk.TopicDefinitionPatch{Partitioner: &hashing, Partitions: &larger})
		require.ErrorContains(t, err, "fixed hash routing")
	}
	for _, payload := range []string{"opened", "closed"} {
		require.NoError(t, topics.PublishToPartitionWithAck(catalog.Inbox, 0, &types.Message{Payload: payload}))
	}
	require.NoError(t, coordinator.RegisterGroup(catalog.Inbox, "saga-worker", 1))
	parts := []coord.CooperativePartition{{Topic: catalog.Inbox, Partition: 0, LifecycleEpoch: topics.GetTopic(catalog.Inbox).Definition().LifecycleEpoch}}
	first, err := coordinator.ReconcileCooperative("saga-worker", "first", 0, 0, parts, nil, false)
	require.NoError(t, err)
	require.Len(t, first.Grants, 1)
	firstToken := protocol.CooperativeToken{RegistrationEpoch: first.RegistrationEpoch, Grant: first.Grants[0]}
	store := sdk.NewEventStore(cfg.BrokerAddrs[0], catalog.State, "saga-cooperative")
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	saga, err := sdk.NewBrokerSagaRuntime(sdk.BrokerSagaRuntimeConfig{
		SagaType: "order", EnvironmentID: "test", ServiceName: "saga-test", Topics: catalog,
	}, client, store)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	input := sdk.BrokerSagaInput{
		SagaID: "order-1", RunID: "run-1", Topic: catalog.Inbox, Group: "saga-worker", Ownership: &firstToken,
		Event: sdk.EventEnvelope{EventID: "order-opened", EventType: "order.opened"},
	}
	apply := func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return []sdk.Command{{Type: "reserve"}}, nil, nil
	}
	retry := errors.New("dependency unavailable")
	fail := func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		return nil, nil, retry
	}
	require.NoError(t, saga.Handle(ctx, input, apply))
	input.Offset = 1
	input.Event = sdk.EventEnvelope{EventID: "order-closed", EventType: "order.closed"}
	require.ErrorIs(t, saga.Handle(ctx, input, fail), retry)
	offset, found := coordinator.GetOffset(input.Group, input.Topic, 0)
	require.True(t, found)
	require.EqualValues(t, 1, offset, "recording a failed attempt must leave its event pending")
	key := saga.StreamKey(input.SagaID, input.RunID)
	stream, err := store.ReadStreamContext(ctx, key)
	require.NoError(t, err)
	require.Len(t, stream.Events, 2)

	_, err = coordinator.ReconcileCooperative(input.Group, first.Member, first.RegistrationEpoch, first.Session, parts, nil, true)
	require.NoError(t, err)
	second, err := coordinator.ReconcileCooperative(input.Group, "second", 0, 0, parts, nil, false)
	require.NoError(t, err)
	require.Len(t, second.Grants, 1)
	require.ErrorContains(t, saga.Handle(ctx, input, apply), "stage broker saga inbox offset")
	require.ErrorIs(t, saga.Handle(ctx, input, fail), retry)
	fenced, err := store.ReadStreamContext(ctx, key)
	require.NoError(t, err)
	require.Equal(t, stream.Events, fenced.Events, "a revoked grant cannot commit either kind of state")

	secondToken := protocol.CooperativeToken{RegistrationEpoch: second.RegistrationEpoch, Grant: second.Grants[0]}
	input.Ownership = &secondToken
	require.NoError(t, saga.Handle(ctx, input, apply))
	duplicateHandler := func(context.Context, *sdk.SagaState, sdk.EventEnvelope) ([]sdk.Command, []sdk.BrokerSagaHistoryDraft, error) {
		t.Error("redelivery ran an already committed transition")
		return nil, nil, nil
	}
	require.NoError(t, saga.Handle(ctx, input, duplicateHandler))
	offset, found = coordinator.GetOffset(input.Group, input.Topic, 0)
	require.True(t, found)
	require.EqualValues(t, 2, offset)
	recovered, err := store.ReadStreamContext(ctx, key)
	require.NoError(t, err)
	require.Len(t, recovered.Events, 3)
	commands, err := admin.BrowseMessages(ctx, sdk.BrowseRequest{
		Topic: catalog.Commands, Partition: int(util.GenerateID(key) % uint64(partitions)), MaxRecords: 10, MaxBytes: 65536,
	})
	require.NoError(t, err)
	require.Len(t, commands.Messages, 2)
}
