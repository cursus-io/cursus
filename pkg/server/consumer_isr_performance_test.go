package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	clustercontroller "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/controller"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/stretchr/testify/require"
)

// Run explicitly against both binaries on the same local machine.
func TestConsumerISRSteadyStatePerformance(t *testing.T) {
	if os.Getenv("RUN_CONSUMER_ISR_STEADY_PERF") != "1" {
		t.Skip("set RUN_CONSUMER_ISR_STEADY_PERF=1")
	}
	nodes := startCommitEvidenceTestCluster(t, true)
	const name = "steady-isr-performance"
	response := nodes[0].handler.HandleCommand("CREATE topic="+name+" partitions=1 replication_factor=3 min_in_sync_replicas=2 idempotent=true", controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	var active *commitEvidenceTestNode
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			meta, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || len(meta.ISR) != 3 || node.handler.TopicManager.GetTopic(name) == nil {
				return false
			}
			if meta.Leader == node.id {
				active = node
			}
		}
		return active != nil
	}, 10*time.Second, 25*time.Millisecond)

	type sender struct {
		node *commitEvidenceTestNode
		info fsm.BrokerInfo
	}
	senders := make([]sender, len(nodes))
	for i, node := range nodes {
		payload, err := node.discover.(clustercontroller.LocalRegistrationProvider).LocalRegistrationPayload()
		require.NoError(t, err)
		senders[i].node = node
		require.NoError(t, json.Unmarshal(payload, &senders[i].info))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	type heartbeatResult struct {
		latencies []time.Duration
		err       error
	}
	results := make(chan heartbeatResult, 1)
	go func() {
		var result heartbeatResult
		defer func() { results <- result }()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, source := range senders {
					started := time.Now()
					proofs := source.node.raft.GetISRManager().BuildCatchupProofs()
					if len(proofs) != 0 {
						result.err = fmt.Errorf("unexpected recovery proof in healthy cluster")
						return
					}
					for _, target := range nodes {
						if err := steadyPerformanceHeartbeat(target, source.info); err != nil {
							result.err = err
							return
						}
					}
					result.latencies = append(result.latencies, time.Since(started))
				}
			}
		}
	}()
	const warmup, measured = 10, 100
	payload := strings.Repeat("x", 512)
	publish := func(i int) {
		request := fmt.Sprintf("PUBLISH topic=%s partition=0 acks=all producerId=steady epoch=1 seqNum=%d isIdempotent=true message=%s", name, i+1, payload)
		response := active.handler.HandleCommand(request, controller.NewClientContext("", 0))
		var ack types.AckResponse
		require.NoError(t, json.Unmarshal([]byte(response), &ack), response)
		require.Equal(t, "OK", ack.Status, response)
		require.Equal(t, uint64(i), ack.LastOffset)
	}
	for i := 0; i < warmup; i++ {
		publish(i)
	}
	started := time.Now()
	for i := warmup; i < warmup+measured; i++ {
		publish(i)
	}
	elapsed := time.Since(started)
	cancel()
	heartbeats := <-results
	require.NoError(t, heartbeats.err)
	require.NotEmpty(t, heartbeats.latencies)
	for _, node := range nodes {
		part, err := node.handler.TopicManager.GetTopic(name).GetPartition(0)
		require.NoError(t, err)
		meta, definition := node.raft.GetFSM().GetLeaderElectionState(name, 0)
		require.Len(t, meta.ISR, 3)
		require.Equal(t, uint64(warmup+measured), part.NextOffset())
		// The ordinary partition-local commit protocol acknowledges durable
		// receipts on every ISR member. A follower's advertised HWM may lag
		// until the next replication request carries the leader's current HWM.
		receipt, err := node.raft.GetFSM().ReadLocalCommitEvidence(partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: 0})
		require.NoError(t, err)
		require.Equal(t, uint64(warmup+measured), receipt.Boundary.End)
		if node == active {
			require.Equal(t, uint64(warmup+measured), part.GetHWM())
		}
		t.Logf("healthy broker=%s hwm=%d leo=%d durable_receipt_end=%d", node.id, part.GetHWM(), part.NextOffset(), receipt.Boundary.End)
	}
	slices.Sort(heartbeats.latencies)
	p95 := heartbeats.latencies[(len(heartbeats.latencies)-1)*95/100]
	t.Logf("healthy acks=all count=%d bytes_per_record=%d elapsed=%s records_per_second=%.2f heartbeat_samples=%d heartbeat_p50=%s heartbeat_p95=%s heartbeat_max=%s",
		measured, len(payload), elapsed, float64(measured)/elapsed.Seconds(), len(heartbeats.latencies),
		heartbeats.latencies[len(heartbeats.latencies)/2], p95, heartbeats.latencies[len(heartbeats.latencies)-1])
	require.Less(t, heartbeats.latencies[len(heartbeats.latencies)-1], time.Second)
}

func steadyPerformanceHeartbeat(target *commitEvidenceTestNode, source fsm.BrokerInfo) error {
	address := net.JoinHostPort(target.config.AdvertisedHost, strconv.Itoa(target.config.DiscoveryPort))
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	connection, err := wire.ClientHandshake(conn, []wire.Compression{wire.CompressionNone})
	if err != nil {
		return err
	}
	payload, err := wire.EncodeCommandPayload(wire.CommandPayload{Fields: map[string]string{
		"node_id": source.ID, "incarnation_id": source.IncarnationID, "auth_token": target.config.InternalAuthToken,
	}})
	if err != nil {
		return err
	}
	if err := connection.WriteFrame(wire.Frame{Kind: wire.KindRequest, Command: wire.CommandHeartbeatCluster, RequestID: 1, Payload: payload}); err != nil {
		return err
	}
	response, err := connection.ReadFrame()
	if err != nil {
		return err
	}
	if response.Kind != wire.KindResponse || response.Command != wire.CommandHeartbeatCluster || response.RequestID != 1 || response.Status != wire.StatusOK {
		return fmt.Errorf("invalid heartbeat response: %v", response.Status)
	}
	return nil
}
