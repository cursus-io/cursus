package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	clusterclient "github.com/cursus-io/cursus/pkg/cluster/client"
	clustercontroller "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/controller"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/stretchr/testify/require"
)

type commitEvidenceTestNode struct {
	id       string
	config   *config.Config
	raft     *replication.RaftReplicationManager
	discover clustercontroller.ServiceDiscovery
	handler  *controller.CommandHandler
	stop     func() error
}

// This fixture uses actual Raft, the broker replication request handler and
// on-disk logs and witnesses. Fixed per-host command ports match the production
// broker router without requiring Docker networking.
func startCommitEvidenceTestNode(t *testing.T, cfg *config.Config, id string) *commitEvidenceTestNode {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	dm := disk.NewDiskManager(cfg)
	tm := topic.NewTopicManager(cfg, dm, nil)
	require.NoError(t, tm.RestoreTopics())
	raft, err := replication.NewRaftReplicationManager(ctx, cfg, id, tm, nil, clusterclient.TCPClusterClient{})
	require.NoError(t, err)
	addr := fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.RaftPort)
	discovery := clustercontroller.NewServiceDiscovery(raft, id, addr, fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.BrokerPort))
	cc := clustercontroller.NewClusterController(ctx, cfg, raft, discovery, id, addr)
	handler := controller.NewCommandHandler(tm, cfg, nil, nil, cc)
	cc.SetLocalProcessor(handler)
	listener, err := net.Listen("tcp", fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.InternalBrokerPort))
	require.NoError(t, err)
	var workers sync.WaitGroup
	workers.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			workers.Go(func() {
				handleConnWithContext(ctx, conn, handler, controller.NewInternalClientContext("", 0))
			})
		}
	})
	var once sync.Once
	var stopErr error
	stop := func() error {
		once.Do(func() {
			cancel()
			_ = listener.Close()
			workers.Wait()
			stopErr = errors.Join(handler.Close(), raft.Shutdown())
			tm.Stop()
			stopErr = errors.Join(stopErr, dm.Shutdown())
		})
		return stopErr
	}
	t.Cleanup(func() { require.NoError(t, stop()) })
	return &commitEvidenceTestNode{id: id, config: cfg, raft: raft, discover: discovery, handler: handler, stop: stop}
}

func reserveCommitEvidencePort(t *testing.T, host string) int {
	t.Helper()
	probe, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	require.NoError(t, err)
	port := probe.Addr().(*net.TCPAddr).Port
	require.NoError(t, probe.Close())
	return port
}

func registerCommitEvidenceTestNode(t *testing.T, leader *commitEvidenceTestNode, node *commitEvidenceTestNode) {
	t.Helper()
	payload, err := node.discover.(clustercontroller.LocalRegistrationProvider).LocalRegistrationPayload()
	require.NoError(t, err)
	var info fsm.BrokerInfo
	require.NoError(t, json.Unmarshal(payload, &info))
	require.True(t, info.PartitionCommitEvidence)
	info.RecoveryProtocol = fsm.RecoveryProtocolVersionCurrent
	payload, err = json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, leader.raft.ApplyCommand("REGISTER", payload))
	for _, member := range []*commitEvidenceTestNode{leader, node} {
		member.raft.GetISRManager().UpdateHeartbeat(node.id)
	}
}

func browseCommitEvidenceTestNode(t *testing.T, node *commitEvidenceTestNode, name string, count int) {
	t.Helper()
	server, client := net.Pipe()
	defer client.Close()
	require.NoError(t, client.SetDeadline(time.Now().Add(10*time.Second)))
	go func() {
		defer server.Close()
		node.handler.HandleBrowseMessagesCommand(server, "BROWSE_MESSAGES topic="+name+" partition=0 from_offset=0")
	}()
	metadata, err := util.ReadWithLength(client)
	require.NoError(t, err)
	require.Contains(t, string(metadata), `"status":"OK"`)
	raw, err := util.ReadWithLength(client)
	require.NoError(t, err)
	batch, err := util.DecodeBatchMessages(raw)
	require.NoError(t, err)
	require.Len(t, batch.Messages, count)
	for index, record := range batch.Messages {
		require.Equal(t, uint64(index), record.Offset)
		require.Equal(t, fmt.Sprintf("receipt-record-%02d", index), record.Payload)
	}
}

func TestClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t *testing.T) {
	for _, syncData := range []bool{true, false} {
		t.Run(fmt.Sprintf("sync_data=%t", syncData), func(t *testing.T) {
			testClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t, syncData)
		})
	}
}

func testClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t *testing.T, syncData bool) {
	t.Helper()
	const name = "receipt-events"
	const numRecords = 8
	commandPort := reserveCommitEvidencePort(t, "127.0.0.21")
	nodes := make([]*commitEvidenceTestNode, 3)
	for index := range nodes {
		cfg := config.DefaultConfig()
		cfg.LogDir = filepath.Join(t.TempDir(), "broker")
		cfg.AdvertisedHost = fmt.Sprintf("127.0.0.%d", 21+index)
		cfg.RaftPort = reserveCommitEvidencePort(t, "127.0.0.1")
		cfg.BrokerPort = commandPort
		cfg.InternalBrokerPort = commandPort
		cfg.InternalAuthToken = "commit-evidence-test-token"
		cfg.EnabledDistribution = true
		cfg.FlushSyncOnAck = syncData
		cfg.DiskMinFreeBytes = 1
		cfg.DiskMinFreePercent = 0.1
		cfg.BootstrapCluster, cfg.BootstrapSoleVoter = index == 0, index == 0
		nodes[index] = startCommitEvidenceTestNode(t, cfg, fmt.Sprintf("receipt-broker-%d", index))
		if index == 0 {
			require.Eventually(t, nodes[0].raft.IsLeader, 10*time.Second, 10*time.Millisecond)
		} else {
			require.NoError(t, nodes[0].raft.AddVoter(nodes[index].id, fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.RaftPort)))
		}
		registerCommitEvidenceTestNode(t, nodes[0], nodes[index])
	}
	for _, node := range nodes {
		for _, peer := range nodes {
			node.raft.GetISRManager().UpdateHeartbeat(peer.id)
		}
	}
	commandCtx := controller.NewClientContext("", 0)
	response := nodes[0].handler.HandleCommand("CREATE topic="+name+" partitions=1 replication_factor=3 min_in_sync_replicas=2 idempotent=true", commandCtx)
	require.True(t, strings.HasPrefix(response, "OK"), response)
	var active, candidate *commitEvidenceTestNode
	var key partitioncommit.Partition
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			meta, definition := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || definition == nil || definition.InstanceID == "" || len(meta.ISR) != 3 || node.handler.TopicManager.GetTopic(name) == nil {
				return false
			}
			key = partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: 0}
			if meta.Leader == node.id {
				active = node
			}
		}
		return active != nil
	}, 10*time.Second, 25*time.Millisecond)

	publish := func(node *commitEvidenceTestNode, index int) {
		t.Helper()
		request := fmt.Sprintf("PUBLISH topic=%s partition=0 acks=all producerId=evidence epoch=1 seqNum=%d isIdempotent=true message=receipt-record-%02d", name, index+1, index)
		response := node.handler.HandleCommand(request, controller.NewClientContext("", 0))
		var ack types.AckResponse
		require.NoError(t, json.Unmarshal([]byte(response), &ack), response)
		require.Equal(t, "OK", ack.Status, response)
		require.Equal(t, uint64(index), ack.LastOffset)
	}
	for i := 0; i < numRecords; i++ {
		publish(active, i)
	}
	for _, node := range nodes {
		witness, err := node.raft.GetFSM().ReadLocalCommitEvidence(key)
		require.NoError(t, err, node.id)
		require.Equal(t, uint64(numRecords), witness.Boundary.End, node.id)
		if node != active {
			candidate = node
		}
	}
	oldWitness, err := candidate.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.NoError(t, candidate.stop())
	restarted := startCommitEvidenceTestNode(t, candidate.config, candidate.id)
	registerCommitEvidenceTestNode(t, nodes[0], restarted)
	witness, err := restarted.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, oldWitness, witness, "broker restart must reopen the durable receipt")
	require.Eventually(t, func() bool {
		member := restarted.raft.GetFSM().GetBroker(restarted.id)
		return member != nil && member.IncarnationEpoch > 1
	}, 10*time.Second, 25*time.Millisecond)

	response = nodes[0].handler.HandleCommand("ELECT_LEADER topic="+name+" partition=0 broker="+restarted.id, controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	require.Eventually(t, func() bool {
		meta, _ := restarted.raft.GetFSM().GetLeaderElectionState(name, 0)
		return meta != nil && meta.Leader == restarted.id
	}, 10*time.Second, 25*time.Millisecond)
	browseCommitEvidenceTestNode(t, restarted, name, numRecords)
	promoted, err := restarted.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Greater(t, promoted.Generation.LeaderEpoch, oldWitness.Generation.LeaderEpoch)
	require.Equal(t, oldWitness.Boundary, promoted.Boundary, "promotion must fence without losing the acknowledged cut")
	publish(restarted, numRecords)
	browseCommitEvidenceTestNode(t, restarted, name, numRecords+1)
	// Take the new leader offline after its ACK. Keep the surviving two
	// brokers live while the real ISR manager elects a replacement.
	require.NoError(t, restarted.stop())
	var survivingLeader *commitEvidenceTestNode
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			if node == candidate {
				continue
			}
			for _, peer := range nodes {
				if peer != candidate {
					node.raft.GetISRManager().UpdateHeartbeat(peer.id)
				}
			}
			meta, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta != nil && meta.Leader == node.id && meta.LeaderEpoch > int(promoted.Generation.LeaderEpoch) && len(meta.ISR) == 2 {
				survivingLeader = node
				return true
			}
		}
		return false
	}, 18*time.Second, 80*time.Millisecond)
	browseCommitEvidenceTestNode(t, survivingLeader, name, numRecords+1)
	publish(survivingLeader, numRecords+1)
	browseCommitEvidenceTestNode(t, survivingLeader, name, numRecords+2)
	t.Logf("verified %d acknowledged offsets and payloads after restart, promotion, and automatic failover", numRecords+2)
}
