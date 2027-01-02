package controller

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/stretchr/testify/require"
)

// Run through the real dispatcher, substituting only the final mutation.
// A dropped or repeated reservation/commit would both fail this test.
func TestConsumerHistoryCommandBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &coordinator.Coordinator{}
		h := newCoordinatorRoutingHandler("local", fsm.NewBrokerFSM(nil, c), c)
		commands := []string{"HEARTBEAT", "GROUP_STATUS", "FETCH_OFFSET", "INIT_PRODUCER_ID", "SEND_OFFSETS_TO_TXN", "END_TXN", "BATCH_COMMIT", "COMMIT_OFFSET"}
		var calls atomic.Int32
		h.commands = nil
		for _, name := range commands {
			h.commands = append(h.commands, commandEntry{prefix: name + " ", handler: func(_ string, _ *ClientContext) string {
				if release, err := c.TryBeginConsumerHistoryPublication(context.Background()); err == nil {
					release()
					return "publication raced dispatch"
				}
				calls.Add(1)
				return "OK"
			}})
		}
		publish, err := c.TryBeginConsumerHistoryPublication(context.Background())
		require.NoError(t, err)
		const perCommand = 8
		n := len(commands) * perCommand
		results := make(chan string, n)
		for _, cmd := range commands {
			for range perCommand {
				go func() {
					results <- h.HandleCommand(cmd+" group=orders", NewClientContext("client", 0))
				}()
			}
		}
		synctest.Wait()
		require.Zero(t, calls.Load())
		require.Empty(t, results)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		require.Equal(t, "ERROR: request_timeout outcome=not_accepted", h.HandleCommandContext(ctx, "END_TXN group=orders", NewClientContext("timeout", 0)))
		require.Zero(t, calls.Load())
		publish()
		for range n {
			require.Equal(t, "OK", <-results)
		}
		require.Equal(t, n, int(calls.Load()))
		done, err := c.TryBeginConsumerHistoryPublication(context.Background())
		require.NoError(t, err)
		done()
	})
}
