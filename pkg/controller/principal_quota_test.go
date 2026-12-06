package controller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPrincipalQuotaIsolationAndRefill(t *testing.T) {
	q := newPrincipalQuotas(principalQuotaLimits{requestsPerSecond: 2, bytesPerSecond: 100, inflight: 1}, []string{"a", "b"})
	now := time.Unix(100, 0)
	release, resp := q.acquire("a", 75, now)
	require.Empty(t, resp)
	require.NotNil(t, release)
	_, resp = q.acquire("a", 1, now)
	require.Contains(t, resp, "limit=inflight")
	otherRelease, resp := q.acquire("b", 100, now)
	require.Empty(t, resp)
	otherRelease()
	release()

	_, resp = q.acquire("a", 26, now)
	require.Contains(t, resp, "limit=request_bytes")
	_, resp = q.acquire("a", 101, now)
	require.Contains(t, resp, "limit=request_too_large retryable=false")
	release, resp = q.acquire("a", 25, now)
	require.Empty(t, resp)
	release()
	_, resp = q.acquire("a", 1, now.Add(499*time.Millisecond))
	require.Contains(t, resp, "limit=requests")
	release, resp = q.acquire("a", 50, now.Add(500*time.Millisecond))
	require.Empty(t, resp)
	release()
}

func TestPrincipalQuotaSharesAnonymousCapacity(t *testing.T) {
	q := newPrincipalQuotas(principalQuotaLimits{requestsPerSecond: 1}, []string{"registered"})
	now := time.Unix(100, 0)
	_, resp := q.acquire("unregistered-a", 1, now)
	require.Empty(t, resp)
	_, resp = q.acquire("unregistered-b", 1, now)
	require.Contains(t, resp, "limit=requests")
	_, resp = q.acquire("registered", 1, now)
	require.Empty(t, resp)
	require.Len(t, q.principal, 1)
}
