package coordinator

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	var m dto.Metric
	require.NoError(t, c.Write(&m))
	return m.GetCounter().GetValue()
}

func startHistory(t *testing.T, c *Coordinator) func() {
	t.Helper()
	release, err := c.TryBeginConsumerHistoryPublication(context.Background())
	require.NoError(t, err)
	return release
}

func TestConsumerHistoryForegroundLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Reproduce a burst arriving in each of multiple segment installations.
		// Virtual time keeps the release and timeout cases deterministic under -race.
		var c Coordinator
		const cycles = 12
		const clients = maxConsumerHistoryWaiters
		admitted := metrics.ConsumerHistoryAdmission.WithLabelValues("admitted")
		full := metrics.ConsumerHistoryAdmission.WithLabelValues("full")
		before, overflow := counterValue(t, admitted), counterValue(t, full)
		for range cycles {
			publish := startHistory(t, &c)
			results := make(chan error, clients)
			finish := make(chan struct{})
			for range clients {
				go func() {
					// Compare the immediate readiness result at the same instant.
					if !errors.Is(c.ConsumerOperationsReadinessError(), ErrConsumerMetadataRecovering) {
						results <- errors.New("publication did not close admission")
						return
					}
					request, err := c.BeginConsumerRequest(context.Background())
					if err != nil {
						results <- err
						return
					}
					defer request.Release()
					done, err := c.admitConsumerOperation()
					if err == nil {
						done()
					}
					results <- err
					<-finish
				}()
			}
			synctest.Wait()
			require.Equal(t, clients, c.consumerAdmission.historyWaiters)
			request, err := c.BeginConsumerRequest(context.Background())
			require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
			require.Zero(t, request)
			time.Sleep(200 * time.Millisecond)
			require.Empty(t, results)
			publish()
			publish()
			for range clients {
				require.NoError(t, <-results)
			}
			_, err = c.TryBeginConsumerHistoryPublication(context.Background())
			require.ErrorIs(t, err, ErrConsumerSnapshotBusy)
			close(finish)
			synctest.Wait()
			require.Zero(t, c.consumerAdmission.foreground)
			require.Zero(t, c.consumerAdmission.historyWaiters)
		}
		require.Equal(t, float64(clients*cycles), counterValue(t, admitted)-before)
		require.Equal(t, float64(cycles), counterValue(t, full)-overflow)
		t.Logf("%d synchronous rejections avoided across %d maintenance bursts; %d overflow requests rejected", clients*cycles, cycles, cycles)
	})
}

func TestConsumerHistoryAdmissionWaitLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		publish := startHistory(t, &c)
		defer publish()
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer cancel()
		started := time.Now()
		_, err := c.BeginConsumerRequest(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 25*time.Millisecond, time.Since(started))
		started = time.Now()
		_, err = c.BeginConsumerRequest(context.Background())
		require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
		require.Equal(t, consumerHistoryWait, time.Since(started))
		require.Zero(t, c.consumerAdmission.historyWaiters)
		require.Zero(t, c.consumerAdmission.foreground)
	})
}

func TestConsumerHistoryRecoveryTakesPriority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c Coordinator
		publish := startHistory(t, &c)
		result := make(chan error, 1)
		go func() { _, err := c.BeginConsumerRequest(context.Background()); result <- err }()
		synctest.Wait()
		require.Equal(t, 1, c.consumerAdmission.historyWaiters)
		recovery := make(chan func(), 1)
		go func() {
			release, err := c.BeginConsumerMetadataRecovery(context.Background())
			if err != nil {
				t.Error(err)
			}
			recovery <- release
		}()
		synctest.Wait()
		require.Len(t, result, 1)
		require.ErrorIs(t, <-result, ErrConsumerMetadataRecovering)
		publish()
		done := <-recovery
		_, err := c.BeginConsumerRequest(context.Background())
		require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
		done()
		request, err := c.BeginConsumerRequest(context.Background())
		require.NoError(t, err)
		// Foreground priority must not block recovery or replace real admission.
		done, err = c.BeginConsumerMetadataRecovery(context.Background())
		require.NoError(t, err)
		_, err = c.admitConsumerOperation()
		require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
		done()
		request.Release()
		request.Release()
		require.Zero(t, c.consumerAdmission.foreground)
	})
}

func BenchmarkConsumerHistoryAdmission(b *testing.B) {
	var c Coordinator
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			request, err := c.BeginConsumerRequest(context.Background())
			if err != nil {
				b.Error(err)
				return
			}
			request.Release()
		}
	})
}

func TestConsumerHistoryStreamPollDefersOnlyForPublication(t *testing.T) {
	var c Coordinator
	publish := startHistory(t, &c)
	_, err := c.TryBeginConsumerStreamRead()
	require.ErrorIs(t, err, ErrConsumerSnapshotBusy)
	require.Zero(t, c.consumerAdmission.historyWaiters)
	publish()
	read, err := c.TryBeginConsumerStreamRead()
	require.NoError(t, err)
	_, err = c.TryBeginConsumerHistoryPublication(context.Background())
	require.ErrorIs(t, err, ErrConsumerSnapshotBusy)
	read.Release()
	recovery, err := c.BeginConsumerMetadataRecovery(context.Background())
	require.NoError(t, err)
	defer recovery()
	_, err = c.TryBeginConsumerStreamRead()
	require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
}
