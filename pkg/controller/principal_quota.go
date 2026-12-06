package controller

import (
	"fmt"
	"sync"
	"time"
)

type principalQuotaLimits struct {
	requestsPerSecond int
	bytesPerSecond    int
	inflight          int
}

type principalQuotas struct {
	limits    principalQuotaLimits
	principal map[string]*principalQuotaBucket
	anonymous principalQuotaBucket
}

type principalQuotaBucket struct {
	mu       sync.Mutex
	inflight int
	requests float64
	bytes    float64
	last     time.Time
}

func newPrincipalQuotas(limits principalQuotaLimits, principals []string) *principalQuotas {
	if limits == (principalQuotaLimits{}) {
		return nil
	}
	q := &principalQuotas{
		limits:    limits,
		principal: make(map[string]*principalQuotaBucket, len(principals)),
	}
	for _, principal := range principals {
		q.principal[principal] = &principalQuotaBucket{}
	}
	return q
}

func (q *principalQuotas) acquire(principal string, requestBytes int, now time.Time) (func(), string) {
	if q == nil {
		return nil, ""
	}
	bucket := q.principal[principal]
	if bucket == nil {
		bucket = &q.anonymous
	}
	bucket.mu.Lock()
	defer bucket.mu.Unlock()

	limits := q.limits
	if limits.inflight > 0 && bucket.inflight >= limits.inflight {
		return nil, quotaResponse("inflight", true)
	}
	if limits.bytesPerSecond > 0 && requestBytes > limits.bytesPerSecond {
		return nil, quotaResponse("request_too_large", false)
	}
	bucket.refill(limits, now)
	if limits.requestsPerSecond > 0 && bucket.requests < 1 {
		return nil, quotaResponse("requests", true)
	}
	if limits.bytesPerSecond > 0 && bucket.bytes < float64(requestBytes) {
		return nil, quotaResponse("request_bytes", true)
	}
	if limits.requestsPerSecond > 0 {
		bucket.requests--
	}
	if limits.bytesPerSecond > 0 {
		bucket.bytes -= float64(requestBytes)
	}
	if limits.inflight <= 0 {
		return nil, ""
	}
	bucket.inflight++
	return func() {
		bucket.mu.Lock()
		bucket.inflight--
		bucket.mu.Unlock()
	}, ""
}

func (b *principalQuotaBucket) refill(limits principalQuotaLimits, now time.Time) {
	requests := float64(limits.requestsPerSecond)
	bytes := float64(limits.bytesPerSecond)
	if b.last.IsZero() {
		b.last, b.requests, b.bytes = now, requests, bytes
		return
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.requests = min(requests, b.requests+elapsed*requests)
		b.bytes = min(bytes, b.bytes+elapsed*bytes)
		b.last = now
	}
}

func quotaResponse(limit string, retryable bool) string {
	return fmt.Sprintf("ERROR: principal_quota_exceeded limit=%s retryable=%t", limit, retryable)
}
