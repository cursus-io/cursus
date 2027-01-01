package client

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/recovery"
	"github.com/cursus-io/cursus/pkg/wire"
)

type TCPClusterClient struct {
	timeout   time.Duration
	authToken string
	tlsConfig *tls.Config
	nextID    uint64
}

func NewTCPClusterClient() *TCPClusterClient {
	return NewSecureTCPClusterClient("", nil)
}

func NewSecureTCPClusterClient(authToken string, tlsConfig *tls.Config) *TCPClusterClient {
	return &TCPClusterClient{
		timeout:   5 * time.Second,
		authToken: authToken,
		tlsConfig: tlsConfig,
	}
}

func (c *TCPClusterClient) dialContext(ctx context.Context, address string) (net.Conn, error) {
	dialer := &net.Dialer{}
	if c.tlsConfig == nil {
		return dialer.DialContext(ctx, "tcp", address)
	}
	tlsDialer := &tls.Dialer{NetDialer: dialer, Config: c.tlsConfig.Clone()}
	return tlsDialer.DialContext(ctx, "tcp", address)
}

func (c *TCPClusterClient) StartHeartbeat(
	ctx context.Context,
	peers []string,
	nodeID, incarnationID, localAddr string,
	discoveryPort int,
	proofProvider func() []fsm.ISRCatchupProof,
	currentLeader ...func() string,
) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	ticker := time.NewTicker(1 * time.Second)
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// Desynchronize proof publication from periodic replica flushes.
				// The independent leader-liveness heartbeat keeps its cadence.
				// #nosec G404 -- Heartbeat scheduling jitter is not security-sensitive randomness.
				ticker.Reset(900*time.Millisecond + time.Duration(rand.Int64N(int64(200*time.Millisecond))))
				var proofs []fsm.ISRCatchupProof
				if proofProvider != nil {
					proofs = proofProvider()
				}
				// Send the same validated proof batch to the elected leader even
				// when it joined after the static peer list was configured.
				var leaderAddr string
				if len(proofs) > 0 && len(currentLeader) > 0 && currentLeader[0] != nil {
					leaderAddr = currentLeader[0]()
				}
				_ = c.sendHeartbeat(ctx, peers, nodeID, incarnationID, localAddr, discoveryPort, proofs, leaderAddr)
			}
		}
	}()
	return func() { cancel(); <-done }
}

// StartLeaderHeartbeat sends a broker liveness session only to the Raft
// leader, which is the sole authority allowed to replicate membership changes.
func (c *TCPClusterClient) StartLeaderHeartbeat(ctx context.Context, leader func() string, nodeID, incarnationID string, discoveryPort int) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	ticker := time.NewTicker(time.Second)
	go func() {
		defer close(done)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if leader != nil && leader() != "" {
					_ = c.sendHeartbeatToLeader(ctx, leader(), nodeID, incarnationID, discoveryPort)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

func (c *TCPClusterClient) sendHeartbeatToLeader(ctx context.Context, leaderAddr, nodeID, incarnationID string, discoveryPort int) error {
	_, err := c.sendRequest(ctx, heartbeatTarget(leaderAddr, discoveryPort), wire.CommandHeartbeatCluster, map[string]string{"node_id": nodeID, "incarnation_id": incarnationID})
	return err
}

// SubmitCatchupProof synchronously presents one completed replica catch-up
// proof to the current Raft leader. Periodic heartbeats remain the fallback,
// while this path prevents live writes from making the proof stale in transit.
func (c *TCPClusterClient) SubmitCatchupProof(
	ctx context.Context,
	leaderAddr, nodeID, incarnationID string,
	discoveryPort int,
	proof fsm.ISRCatchupProof,
) error {
	body, err := json.Marshal([]fsm.ISRCatchupProof{proof})
	if err != nil {
		return fmt.Errorf("marshal ISR catch-up proof: %w", err)
	}
	_, err = c.sendRequest(ctx, heartbeatTarget(leaderAddr, discoveryPort), wire.CommandHeartbeatCluster, map[string]string{
		"node_id": nodeID, "incarnation_id": incarnationID, "catchup_proofs": string(body),
	})
	return err
}

func (c *TCPClusterClient) sendHeartbeat(
	ctx context.Context,
	peers []string,
	nodeID, incarnationID, localAddr string,
	discoveryPort int,
	proofs []fsm.ISRCatchupProof,
	leaderAddr string,
) error {
	apiPort := discoveryPort
	if apiPort == 0 {
		apiPort = 8000
	}

	fields := map[string]string{"node_id": nodeID, "incarnation_id": incarnationID}
	if len(proofs) > 0 {
		body, err := json.Marshal(proofs)
		if err != nil {
			return fmt.Errorf("marshal heartbeat proofs: %w", err)
		}
		fields["catchup_proofs"] = string(body)
	}

	targets := make([]string, 0, len(peers)+2)
	targets = append(targets, peers...)
	targets = append(targets, localAddr)
	if leaderAddr != "" {
		targets = append(targets, leaderAddr)
	}
	seen := make(map[string]struct{}, len(targets))
	var workers sync.WaitGroup
	for _, peer := range targets {
		target := heartbeatTarget(peer, apiPort)
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		workers.Add(1)
		go func(target string) {
			defer workers.Done()
			// Use short timeout for heartbeat connection
			heartbeatCtx, cancel := context.WithTimeout(ctx, time.Second)
			_, _ = c.sendRequest(heartbeatCtx, target, wire.CommandHeartbeatCluster, fields)
			cancel()
		}(target)
	}
	workers.Wait()
	return nil
}

// FetchReplicaCatchup requests one bounded committed-log range from the
// partition leader's authenticated discovery endpoint.
func (c *TCPClusterClient) FetchReplicaCatchup(
	ctx context.Context,
	leaderAddr string,
	discoveryPort int,
	request fsm.ReplicaCatchupRequest,
) (result fsm.ReplicaCatchupBatch, resultErr error) {
	defer func() { metrics.RecordRecoveryAttempt(metrics.RecoveryCatchupRPC, resultErr) }()
	data, err := json.Marshal(request)
	if err != nil {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("marshal replica catch-up request: %w", err)
	}
	response, err := c.sendRequest(ctx, heartbeatTarget(leaderAddr, discoveryPort), wire.CommandReplicaCatchup, map[string]string{
		"request": string(data),
	})
	metrics.RecordRecoveryBytes(metrics.RecoveryCatchupRPC, metrics.RecoveryTransferBytes, int64(len(response)))
	if err != nil {
		return fsm.ReplicaCatchupBatch{}, err
	}
	var batch fsm.ReplicaCatchupBatch
	if err := json.Unmarshal(response, &batch); err != nil {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("decode replica catch-up response: %w", err)
	}
	return batch, nil
}

func heartbeatTarget(peer string, discoveryPort int) string {
	address := peer
	if _, suffix, ok := strings.Cut(peer, "@"); ok {
		address = suffix
	}
	host := address
	if parsedHost, _, err := net.SplitHostPort(address); err == nil {
		host = parsedHost
	}
	return net.JoinHostPort(host, strconv.Itoa(discoveryPort))
}

func (c *TCPClusterClient) JoinCluster(peers []string, nodeID, addr string, discoveryPort int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return c.joinClusterWithContextAndShards(ctx, peers, nodeID, addr, discoveryPort, 0)
}

func (c *TCPClusterClient) JoinClusterWithTransactionCoordinatorShards(peers []string, nodeID, addr string, discoveryPort, shardCount int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	return c.joinClusterWithContextAndShards(ctx, peers, nodeID, addr, discoveryPort, shardCount)
}

func (c *TCPClusterClient) JoinClusterContext(ctx context.Context, peers []string, nodeID, addr string, discoveryPort, shardCount int) error {
	return c.joinClusterWithContextAndShards(ctx, peers, nodeID, addr, discoveryPort, shardCount)
}

func (c *TCPClusterClient) JoinClusterRegistrationContext(ctx context.Context, peers []string, nodeID, addr string, discoveryPort, shardCount int, registration []byte) error {
	return c.joinClusterWithContextAndShards(ctx, peers, nodeID, addr, discoveryPort, shardCount, string(registration))
}

func (c *TCPClusterClient) joinClusterWithContext(ctx context.Context, peers []string, nodeID, addr string, discoveryPort int) error {
	return c.joinClusterWithContextAndShards(ctx, peers, nodeID, addr, discoveryPort, 0)
}

func (c *TCPClusterClient) joinClusterWithContextAndShards(ctx context.Context, peers []string, nodeID, addr string, discoveryPort, shardCount int, registration ...string) error {
	apiPort := discoveryPort
	if apiPort == 0 {
		apiPort = 8000
	}

	seedHosts := c.extractSeedHosts(peers, addr)
	if len(seedHosts) == 0 {
		return fmt.Errorf("no seed hosts available")
	}

	for attempt := 1; attempt <= 5; attempt++ {
		for _, seed := range seedHosts {
			hostOnly := seed
			if strings.Contains(seed, ":") {
				if h, _, err := net.SplitHostPort(seed); err == nil {
					hostOnly = h
				}
			}
			targetAddr := net.JoinHostPort(hostOnly, fmt.Sprintf("%d", apiPort))

			// A single unresponsive seed must not consume the complete cluster join
			// deadline. Keep each connection attempt bounded while retaining the
			// caller's cancellation and overall deadline as the outer limit.
			attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
			err := c.sendJoinCommand(attemptCtx, targetAddr, nodeID, addr, shardCount, registration...)
			cancel()
			if err == nil {
				return nil
			}
		}
		// Respect context cancellation while retrying
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(1 * time.Second):
		}
	}

	return fmt.Errorf("failed to join cluster after 5 attempts")
}

func (c *TCPClusterClient) sendJoinCommand(ctx context.Context, addr, nodeID, localAddr string, shardCount int, registration ...string) error {
	fields := map[string]string{"node_id": nodeID, "address": localAddr}
	if len(registration) > 0 && registration[0] != "" {
		// Older JOIN servers decode this JSON strictly but accept additional
		// Wire command fields. Keep additive capabilities outside the JSON.
		var report map[string]json.RawMessage
		if err := json.Unmarshal([]byte(registration[0]), &report); err != nil {
			return fmt.Errorf("decode join registration: %w", err)
		}
		originalFields := len(report)
		if raw, ok := report["failure_domain"]; ok {
			var domain string
			if err := json.Unmarshal(raw, &domain); err != nil {
				return fmt.Errorf("decode join failure domain: %w", err)
			}
			delete(report, "failure_domain")
			if domain != "" {
				fields["failure_domain"] = domain
			}
		}
		for _, name := range []string{"partition_commit_evidence", "partition_local_commit", "partition_local_readmission"} {
			if raw, ok := report[name]; ok {
				var ready bool
				if err := json.Unmarshal(raw, &ready); err != nil {
					return fmt.Errorf("decode join capability %s: %w", name, err)
				}
				if ready {
					fields[name] = "true"
				}
				delete(report, name)
			}
		}
		fields["registration"] = registration[0]
		if len(report) != originalFields {
			legacy, err := json.Marshal(report)
			if err != nil {
				return fmt.Errorf("encode compatible join registration: %w", err)
			}
			fields["registration"] = string(legacy)
		}
	}
	if shardCount > 0 {
		fields["transaction_coordinator_shards"] = strconv.Itoa(shardCount)
	}
	response, err := c.sendRequest(ctx, addr, wire.CommandJoinCluster, fields)
	if err != nil {
		return err
	}

	var jr struct {
		Success bool   `json:"success"`
		Error   string `json:"error"`
	}
	if err := json.Unmarshal(response, &jr); err != nil {
		return err
	}

	if !jr.Success {
		return fmt.Errorf("%s", jr.Error)
	}

	return nil
}

func (c *TCPClusterClient) sendRequest(
	ctx context.Context,
	address string,
	command wire.Command,
	fields map[string]string,
) ([]byte, error) {
	conn, err := c.dialContext(ctx, address)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	stopCancellation := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stopCancellation()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(c.timeout))
	}

	connection, err := wire.ClientHandshake(recovery.MeterConnection(ctx, conn), []wire.Compression{wire.CompressionNone})
	if err != nil {
		return nil, err
	}
	requestFields := make(map[string]string, len(fields))
	for key, value := range fields {
		requestFields[key] = value
	}
	if c.authToken != "" {
		requestFields["auth_token"] = c.authToken
	}
	payload, err := wire.EncodeCommandPayload(wire.CommandPayload{Fields: requestFields})
	if err != nil {
		return nil, err
	}
	requestID := atomic.AddUint64(&c.nextID, 1)
	if err := connection.WriteFrame(wire.Frame{
		Kind: wire.KindRequest, Command: command, RequestID: requestID, Payload: payload,
	}); err != nil {
		return nil, err
	}
	response, err := connection.ReadFrame()
	if err != nil {
		return nil, err
	}
	if response.Kind != wire.KindResponse || response.Command != command || response.RequestID != requestID {
		return nil, fmt.Errorf(
			"cluster Wire v2 response correlation mismatch: request=%d/%s response=%d/%s",
			requestID, command, response.RequestID, response.Command,
		)
	}
	if response.Status == wire.StatusError {
		brokerError, decodeErr := wire.DecodeError(response.Payload)
		if decodeErr != nil {
			return nil, fmt.Errorf("decode cluster Wire v2 error: %w", decodeErr)
		}
		return nil, wire.NewBrokerError(brokerError)
	}
	if response.Status != wire.StatusOK {
		return nil, fmt.Errorf("unexpected cluster Wire v2 status %d", response.Status)
	}
	return response.Payload, nil
}

func (c *TCPClusterClient) extractSeedHosts(peers []string, localAddr string) []string {
	seedHosts := make([]string, 0, len(peers))
	for _, p := range peers {
		addrOnly := p
		if strings.Contains(p, "@") {
			addrOnly = strings.Split(p, "@")[1]
		}
		if addrOnly != localAddr {
			seedHosts = append(seedHosts, addrOnly)
		}
	}
	return seedHosts
}
