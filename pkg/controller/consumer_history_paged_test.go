package controller

import (
	"context"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryReadBudgetYieldsAndCancels(t *testing.T) {
	for _, tc := range []struct {
		name    string
		records int64
		bytes   int64
	}{
		{name: "records", records: 1, bytes: 1 << 20},
		{name: "bytes", records: 1 << 20, bytes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := consumerHistoryReadBudget{recordsPerSecond: tc.records, bytesPerSecond: tc.bytes}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- budget.wait(ctx, []types.Message{{Payload: "data"}}) }()
			select {
			case err := <-done:
				t.Fatalf("scan budget failed to yield: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("scan budget ignored cancellation")
			}
		})
	}
}
