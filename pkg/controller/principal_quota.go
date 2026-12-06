package controller

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/metrics"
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

func principalQuotasFromConfig(cfg *config.Config) *principalQuotas {
	if cfg == nil || cfg.PrincipalQuota == (config.PrincipalQuotaConfig{}) {
		return nil
	}
	principals := make([]string, 0, len(cfg.SASLUsers))
	if cfg.EnableSASL {
		for _, user := range cfg.SASLUsers {
			principals = append(principals, user.Principal)
		}
	}
	return newPrincipalQuotas(principalQuotaLimits{
		requestsPerSecond: cfg.PrincipalQuota.RequestsPerSecond,
		bytesPerSecond:    cfg.PrincipalQuota.BytesPerSecond,
		inflight:          cfg.PrincipalQuota.MaxInflight,
	}, principals)
}

// AcquireClientRequestQuota charges the decoded payload before command dispatch.
func (ch *CommandHandler) AcquireClientRequestQuota(data []byte, isBatch bool, ctx *ClientContext) (func(), string) {
	if ch.principalQuotas == nil || (ctx != nil && ctx.Internal) {
		return nil, ""
	}
	principal := principalFromContext(ctx)
	if !isBatch {
		// The existing argument parser treats everything after message= as
		// payload. Avoid scanning or copying it as part of authentication.
		header, _, _ := bytes.Cut(data, []byte("message="))
		if bytes.Contains(header, []byte("principal=")) {
			input := decodeCommandInput(string(header))
			candidate := strings.TrimSpace(input.Args["principal"])
			token := input.Args["auth_token"]
			if input.Name == "AUTH" {
				token = input.Args["token"]
			}
			if candidate != "" && token != "" && ch.validateSASLToken(candidate, token) {
				principal = candidate
			}
		}
	}
	return ch.principalQuotas.acquire(principal, len(data), time.Now())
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
	metrics.RequestAdmissionRejections.WithLabelValues("principal_" + limit).Inc()
	if retryable {
		return fmt.Sprintf("ERROR: principal_quota_exceeded limit=%s retryable=true class=availability", limit)
	}
	return fmt.Sprintf("ERROR: principal_quota_exceeded limit=%s retryable=false class=validation", limit)
}
