package server

import (
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/controller"
	"github.com/stretchr/testify/require"
)

func TestPrincipalQuotaAdmissionAcrossConnections(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnableSASL = true
	cfg.SASLUsers = []config.SASLUser{
		{Principal: "noisy", Token: "noisy-test-token"},
		{Principal: "quiet", Token: "quiet-test-token"},
	}
	cfg.PrincipalQuota.MaxInflight = 1
	handler := controller.NewCommandHandler(nil, cfg, nil, nil, nil)
	noisy := controller.NewClientContext("default-group", 0)
	noisy.Principal, noisy.Authenticated = "noisy", true
	release, response := handler.AcquireClientRequestQuota([]byte("HELP"), false, noisy)
	require.Empty(t, response)
	require.NotNil(t, release)
	defer func() {
		if release != nil {
			release()
		}
	}()

	send := func(command string, ctx *controller.ClientContext) string {
		t.Helper()
		client, server := newTestConnPair(t)
		done := make(chan error, 1)
		go func() {
			_, err := processMessage([]byte(command), handler, ctx, server)
			done <- err
		}()
		got := readFramed(t, client)
		require.NoError(t, <-done)
		return got
	}
	require.Contains(t, send("HELP", noisy), "principal_quota_exceeded")
	reconnect := controller.NewClientContext("default-group", 0)
	require.Contains(t, send("AUTH principal=noisy token=noisy-test-token client_id=changed", reconnect), "principal_quota_exceeded")
	require.False(t, reconnect.Authenticated)
	require.Contains(t, send("AUTH principal=noisy token=wrong", reconnect), "authentication_failed")
	quiet := controller.NewClientContext("default-group", 0)
	require.Contains(t, send("AUTH principal=quiet token=quiet-test-token", quiet), "authenticated=true")
	require.Contains(t, send("HELP", quiet), "OK commands=")
	internal := controller.NewInternalClientContext("default-group", 0)
	internal.Principal, internal.Authenticated = noisy.Principal, noisy.Authenticated
	internalRelease, internalResponse := handler.AcquireClientRequestQuota([]byte("HELP"), false, internal)
	require.Empty(t, internalResponse)
	require.Nil(t, internalRelease)
	release()
	release = nil
	require.Contains(t, send("AUTH principal=noisy token=noisy-test-token", reconnect), "authenticated=true")
}
