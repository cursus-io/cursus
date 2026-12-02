package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/sdk"
	"github.com/stretchr/testify/require"
)

func TestCooperativeGoConsumesNewPartitionsWhileWorkersStayRunning(t *testing.T) {
	cfg, cd, topics := cooperativeWireFixture(t, true)
	cfg.Topic = "online-growth"
	cfg.Mode = sdk.ModeStreaming
	cfg.AutoOffsetReset = sdk.AutoOffsetResetEarliest
	cfg.EnableAutoCommit = true
	require.NoError(t, topics.CreateTopic(cfg.Topic, 1, false, false))
	require.NoError(t, topics.PublishToPartitionWithAck(cfg.Topic, 0, &types.Message{Payload: "before"}))

	first, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	second, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Second)
	defer cancel()
	done := make(chan error, 2)
	var mu sync.Mutex
	seen := make(map[string]int)
	handler := func(_ context.Context, msg sdk.CooperativeMessage) error {
		mu.Lock()
		seen[msg.Payload]++
		mu.Unlock()
		return nil
	}
	go func() { done <- first.Run(ctx, handler) }()
	require.Eventually(t, func() bool {
		offset, ok := cd.GetOffset(cfg.GroupID, cfg.Topic, 0)
		return ok && offset == 1
	}, 6*time.Second, 20*time.Millisecond)
	before := cd.ExportGroupState(cfg.GroupID)
	require.Len(t, before.Cooperative.Current, 1)
	retained := before.Cooperative.Current[0]
	go func() { done <- second.Run(ctx, handler) }()
	require.Eventually(t, func() bool {
		state := cd.ExportGroupState(cfg.GroupID)
		return state.Cooperative != nil && len(state.Cooperative.Members) == 2
	}, 5*time.Second, 20*time.Millisecond)

	admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: cfg.BrokerAddrs, RequestTimeoutMS: 1000})
	require.NoError(t, err)
	partitions := 4
	definition, err := admin.CreateTopicContext(ctx, cfg.Topic, sdk.TopicDefinitionPatch{Partitions: &partitions})
	require.NoError(t, err)
	require.Equal(t, 4, definition.Partitions)
	for p, body := range []string{"retained", "new-1", "new-2", "new-3"} {
		require.NoError(t, topics.PublishToPartitionWithAck(cfg.Topic, p, &types.Message{Payload: body}))
	}
	require.Eventually(t, func() bool {
		for p, want := range []uint64{2, 1, 1, 1} {
			if got, ok := cd.GetOffset(cfg.GroupID, cfg.Topic, p); !ok || got != want {
				return false
			}
		}
		return true
	}, 6*time.Second, 20*time.Millisecond)
	after := cd.ExportGroupState(cfg.GroupID)
	require.Equal(t, before.RegistrationEpoch, after.RegistrationEpoch)
	require.Equal(t, []int{0, 1, 2, 3}, after.Partitions)
	require.Contains(t, after.Cooperative.Current, retained)
	require.EqualValues(t, 2, first.Stats().WorkerStarts)
	require.Zero(t, first.Stats().WorkerStops)
	require.EqualValues(t, 2, second.Stats().WorkerStarts)

	cancel()
	for range 2 {
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(3 * time.Second):
			t.Fatal("consumer did not stop after cancellation")
		}
	}
	require.Equal(t, map[string]int{"before": 1, "retained": 1, "new-1": 1, "new-2": 1, "new-3": 1}, seen)
}
