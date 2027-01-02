package coordinator

import (
	"context"
	"time"

	"github.com/cursus-io/cursus/pkg/metrics"
)

// Wait only at request boundaries, before acquiring any lifecycle, coordinator
// or FSM locks. Actual recovery must never depend on one of these requests.
const (
	consumerHistoryWait       = time.Second
	maxConsumerHistoryWaiters = 128
)

// ConsumerRequest is a request-scoped guard against history publication.
// Use on the acquiring goroutine only. Do not copy after acquisition.
type ConsumerRequest struct {
	gate *consumerAdmission
}

// Release drops the guard. The zero value and repeated releases are safe.
func (r *ConsumerRequest) Release() {
	if g := r.gate; g != nil {
		r.gate = nil
		g.mu.Lock()
		g.foreground--
		g.mu.Unlock()
	}
}

// BeginConsumerRequest gives a foreground request priority over an optional
// history publication. It does not authorize a consumer operation or prevent
// recovery. The normal counted admission and ownership checks still apply.
// Callers must release before a long poll, socket write or stream idle wait.
func (c *Coordinator) BeginConsumerRequest(ctx context.Context) (ConsumerRequest, error) {
	return c.beginConsumerRequest(ctx, false)
}

// TryBeginConsumerStreamRead lets an established stream defer an idle poll
// instead of queueing or closing the connection during history publication.
// Only ErrConsumerSnapshotBusy means retry on the next poll.
func (c *Coordinator) TryBeginConsumerStreamRead() (ConsumerRequest, error) {
	return c.beginConsumerRequest(context.Background(), true)
}

func (c *Coordinator) beginConsumerRequest(ctx context.Context, stream bool) (ConsumerRequest, error) {
	if c == nil || c.standalone {
		return ConsumerRequest{}, nil
	}
	g := &c.consumerAdmission
	g.mu.Lock()
	if !g.unavailableLocked() {
		g.foreground++
		g.mu.Unlock()
		return ConsumerRequest{gate: g}, nil
	}
	if !g.historyOnlyLocked() {
		g.mu.Unlock()
		return ConsumerRequest{}, ErrConsumerMetadataRecovering
	}
	if stream {
		g.mu.Unlock()
		metrics.ConsumerHistoryAdmission.WithLabelValues("stream_deferred").Inc()
		return ConsumerRequest{}, ErrConsumerSnapshotBusy
	}
	if g.historyWaiters >= maxConsumerHistoryWaiters {
		g.mu.Unlock()
		metrics.ConsumerHistoryAdmission.WithLabelValues("full").Inc()
		return ConsumerRequest{}, ErrConsumerMetadataRecovering
	}
	g.historyWaiters++
	started := time.Now()
	// Waiters also exclude the next publication. Hand off to foreground
	// under the same mutex, even if the publisher immediately retries.
	changed := g.changed
	g.mu.Unlock()
	return g.awaitHistory(ctx, changed, started)
}

func (g *consumerAdmission) historyOnlyLocked() bool {
	return g.publishingHistory && g.recoveries == 1 && !g.recoveryRequiredLocked()
}

func (g *consumerAdmission) awaitHistory(ctx context.Context, changed <-chan struct{}, started time.Time) (ConsumerRequest, error) {
	deadline := started.Add(consumerHistoryWait)
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-changed:
		}
		g.mu.Lock()
		outcome := "admitted"
		var err error
		switch {
		case ctx.Err() != nil:
			outcome, err = "cancelled", ctx.Err()
		case !time.Now().Before(deadline):
			outcome, err = "timeout", ErrConsumerMetadataRecovering
		case g.historyOnlyLocked():
			changed = g.changed
			g.mu.Unlock()
			continue
		case g.unavailableLocked():
			outcome, err = "recovery", ErrConsumerMetadataRecovering
		default:
			g.foreground++
		}
		g.historyWaiters--
		g.mu.Unlock()
		metrics.ConsumerHistoryWaitSeconds.Observe(time.Since(started).Seconds())
		metrics.ConsumerHistoryAdmission.WithLabelValues(outcome).Inc()
		if err != nil {
			return ConsumerRequest{}, err
		}
		return ConsumerRequest{gate: g}, nil
	}
}
