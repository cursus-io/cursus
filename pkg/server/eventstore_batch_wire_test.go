package server

import (
	"fmt"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/sdk"
	"github.com/stretchr/testify/require"
)

func TestEventStoreBatchReusesTransactionIdentityThroughWire(t *testing.T) {
	cfg, _, topics := cooperativeWireFixture(t, false, func(cfg *config.Config) {
		cfg.MaxTransactions = 2
	})
	require.NoError(t, topics.CreateTopic("events", 1, true, true))
	store := sdk.NewEventStore(cfg.BrokerAddrs[0], "events", "batch-test")
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	const batches = 8
	const batchSize = 2
	payloads := make([]string, 0, batches*batchSize)
	for batch := 0; batch < batches; batch++ {
		events := []sdk.Event{
			{Type: "debit", Payload: fmt.Sprintf("debit-%d", batch)},
			{Type: "credit", Payload: fmt.Sprintf("credit-%d", batch)},
		}
		require.NoError(t, store.AppendBatch("account-1", uint64(len(payloads)), events), "batch %d", batch)
		for _, event := range events {
			payloads = append(payloads, event.Payload)
		}
	}

	// Abort after staging the first event, then reuse the ID for the next batch.
	require.Error(t, store.AppendBatch("account-1", uint64(len(payloads)), []sdk.Event{
		{Type: "uncommitted", Payload: "must stay invisible"},
		{Type: "invalid"},
	}))

	client, err := sdk.NewConsumerClient(cfg)
	require.NoError(t, err)
	separate, err := client.NewTransactionalProducer("separate-producer")
	require.NoError(t, err, "repeated batches must leave the second transaction identity available")
	require.NoError(t, separate.Begin())
	require.NoError(t, separate.AppendStream("events", "account-2", 1, sdk.Message{
		SeqNum: 1, EventType: "deposit", Payload: "separate deposit",
	}))
	require.NoError(t, separate.Commit())

	// Reuse an existing identity while both slots are occupied.
	final := sdk.Event{Type: "audit", Payload: "final audit"}
	require.NoError(t, store.AppendBatch("account-1", uint64(len(payloads)), []sdk.Event{final}))
	payloads = append(payloads, final.Payload)
	stream, err := store.ReadStream("account-1")
	require.NoError(t, err)
	require.Len(t, stream.Events, len(payloads))
	for i, event := range stream.Events {
		require.EqualValues(t, i+1, event.Version)
		require.Equal(t, payloads[i], event.Payload)
	}
	other, err := store.ReadStream("account-2")
	require.NoError(t, err)
	require.Len(t, other.Events, 1)
	require.Equal(t, "separate deposit", other.Events[0].Payload)

	// Concurrent calls on the same store must take turns using its single ID.
	keys := []string{"concurrent-1", "concurrent-2"}
	start := make(chan struct{})
	results := make(chan error, len(keys))
	for _, key := range keys {
		go func() {
			<-start
			results <- store.AppendBatch(key, 0, []sdk.Event{{Type: "deposit", Payload: key}})
		}()
	}
	close(start)
	for range keys {
		require.NoError(t, <-results)
	}
	for _, key := range keys {
		stream, err := store.ReadStream(key)
		require.NoError(t, err)
		require.Len(t, stream.Events, 1)
		require.Equal(t, key, stream.Events[0].Payload)
	}
}
