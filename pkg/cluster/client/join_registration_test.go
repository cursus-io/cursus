package client

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/stretchr/testify/require"
)

func TestJoinTransmitsOriginalProcessRegistration(t *testing.T) {
	registration := `{"id":"new","incarnation_id":"process-now","recovery_protocol":2}`
	payload := receiveJoinRegistration(t, registration)
	require.Equal(t, registration, payload.Fields["registration"])
	require.Empty(t, payload.Fields["failure_domain"])
}

func TestJoinCarriesLabelOutsideLegacyRegistration(t *testing.T) {
	payload := receiveJoinRegistration(t, `{"id":"new","incarnation_id":"process-now","recovery_protocol":2,"failure_domain":"rack-2"}`)
	var legacy struct {
		ID               string `json:"id"`
		IncarnationID    string `json:"incarnation_id"`
		RecoveryProtocol int    `json:"recovery_protocol"`
	}
	decoder := json.NewDecoder(strings.NewReader(payload.Fields["registration"]))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&legacy))
	require.Equal(t, "new", legacy.ID)
	require.Equal(t, "process-now", legacy.IncarnationID)
	require.Equal(t, 2, legacy.RecoveryProtocol)
	require.Equal(t, "rack-2", payload.Fields["failure_domain"])
}

func TestJoinCarriesPartitionCommitCapabilitiesOutsideLegacyRegistration(t *testing.T) {
	payload := receiveJoinRegistration(t, `{"id":"new","incarnation_id":"process-now","recovery_protocol":2,"partition_commit_evidence":true,"partition_local_commit":true,"partition_local_readmission":true}`)
	require.JSONEq(t, `{"id":"new","incarnation_id":"process-now","recovery_protocol":2}`, payload.Fields["registration"])
	for _, name := range []string{"partition_commit_evidence", "partition_local_commit", "partition_local_readmission"} {
		require.Equal(t, "true", payload.Fields[name])
	}
}

func receiveJoinRegistration(t *testing.T, registration string) wire.CommandPayload {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = listener.Close() }()
	_, portText, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	received := make(chan wire.CommandPayload, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		connection, err := wire.ServerHandshake(conn, []wire.Compression{wire.CompressionNone})
		if err != nil {
			return
		}
		request, err := connection.ReadFrame()
		if err != nil {
			return
		}
		payload, err := wire.DecodeCommandPayload(request.Payload)
		if err != nil {
			return
		}
		received <- payload
		_ = connection.WriteFrame(wire.Frame{Kind: wire.KindResponse, Command: request.Command, Status: wire.StatusOK, RequestID: request.RequestID, Payload: []byte(`{"success":true}`)})
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = NewTCPClusterClient().JoinClusterRegistrationContext(ctx, []string{listener.Addr().String()}, "new", "127.0.0.2:7000", port, 7, []byte(registration))
	require.NoError(t, err)
	<-done
	select {
	case payload := <-received:
		require.Equal(t, "7", payload.Fields["transaction_coordinator_shards"])
		require.Equal(t, "new", payload.Fields["node_id"])
		return payload
	default:
		t.Fatal("JOIN did not arrive")
		return wire.CommandPayload{}
	}
}
