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
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster"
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
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type commitEvidenceTestNode struct {
	id       string
	config   *config.Config
	disk     *disk.DiskManager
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
	discoveryServer := cluster.NewSecureClusterServer(discovery, cfg.InternalAuthToken, nil)
	_, err = discoveryServer.Start(fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.DiscoveryPort))
	require.NoError(t, err)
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
			cc.StopReplicaCatchup()
			_ = listener.Close()
			workers.Wait()
			stopErr = errors.Join(discoveryServer.Close(), handler.Close(), raft.Shutdown())
			tm.Stop()
			stopErr = errors.Join(stopErr, dm.Shutdown())
		})
		return stopErr
	}
	t.Cleanup(func() { require.NoError(t, stop()) })
	return &commitEvidenceTestNode{id: id, config: cfg, disk: dm, raft: raft, discover: discovery, handler: handler, stop: stop}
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
	require.True(t, info.PartitionLocalReadmission)
	info.RecoveryProtocol = fsm.RecoveryProtocolVersionCurrent
	payload, err = json.Marshal(info)
	require.NoError(t, err)
	require.NoError(t, leader.raft.ApplyCommand("REGISTER", payload))
	for _, member := range []*commitEvidenceTestNode{leader, node} {
		member.raft.GetISRManager().UpdateHeartbeat(node.id)
	}
}

func awaitCommitEvidenceRegistrations(t *testing.T, nodes []*commitEvidenceTestNode) {
	t.Helper()
	wanted := make(map[string]string, len(nodes))
	for _, node := range nodes {
		payload, err := node.discover.(clustercontroller.LocalRegistrationProvider).LocalRegistrationPayload()
		require.NoError(t, err)
		var info fsm.BrokerInfo
		require.NoError(t, json.Unmarshal(payload, &info))
		require.NotEmpty(t, info.IncarnationID)
		wanted[info.ID] = info.IncarnationID
	}
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			for id, incarnation := range wanted {
				node.raft.GetISRManager().UpdateHeartbeat(id)
				member := node.raft.GetFSM().GetBroker(id)
				if member == nil || member.IncarnationID != incarnation {
					return false
				}
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)
}

func browseCommitEvidenceTestNode(t *testing.T, node *commitEvidenceTestNode, name string, count int) {
	t.Helper()
	server, client := net.Pipe()
	defer func() { _ = client.Close() }()
	require.NoError(t, client.SetDeadline(time.Now().Add(10*time.Second)))
	go func() {
		defer func() { _ = server.Close() }()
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

func publishCommitEvidenceRecord(t *testing.T, node *commitEvidenceTestNode, name string, index int, live ...*commitEvidenceTestNode) {
	t.Helper()
	for _, observer := range live {
		for _, member := range live {
			observer.raft.GetISRManager().UpdateHeartbeat(member.id)
		}
	}
	request := fmt.Sprintf("PUBLISH topic=%s partition=0 acks=all producerId=evidence epoch=1 seqNum=%d isIdempotent=true message=receipt-record-%02d", name, index+1, index)
	response := node.handler.HandleCommand(request, controller.NewClientContext("", 0))
	var ack types.AckResponse
	require.NoError(t, json.Unmarshal([]byte(response), &ack), response)
	require.Equal(t, "OK", ack.Status, response)
	require.Equal(t, uint64(index), ack.LastOffset)
}

func TestClusterCommitEvidenceSurvivesRetention(t *testing.T) {
	for _, syncData := range []bool{true, false} {
		t.Run(fmt.Sprintf("sync_data=%t", syncData), func(t *testing.T) {
			testClusterCommitEvidenceSurvivesRetention(t, syncData)
		})
	}
}

func testClusterCommitEvidenceSurvivesRetention(t *testing.T, syncData bool) {
	t.Helper()
	const name = "retained-receipts"
	nodes := startCommitEvidenceTestCluster(t, syncData)
	response := nodes[0].handler.HandleCommand("CREATE topic="+name+" partitions=1 replication_factor=3 min_in_sync_replicas=2 idempotent=true", controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	var leader, candidate *commitEvidenceTestNode
	var key partitioncommit.Partition
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			meta, definition := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || definition == nil || definition.InstanceID == "" || len(meta.ISR) != 3 || node.handler.TopicManager.GetTopic(name) == nil {
				return false
			}
			key = partitioncommit.Partition{TopicInstanceID: definition.InstanceID, ID: 0}
			if meta.Leader == node.id {
				leader = node
			} else {
				candidate = node
			}
		}
		return leader != nil && candidate != nil
	}, 10*time.Second, 25*time.Millisecond)

	leaderPartition, err := leader.handler.TopicManager.GetTopic(name).GetPartition(0)
	require.NoError(t, err)
	candidatePartition, err := candidate.handler.TopicManager.GetTopic(name).GetPartition(0)
	require.NoError(t, err)
	storage, err := leader.disk.GetHandler(name, 0)
	require.NoError(t, err)
	dh := storage.(*disk.DiskHandler)

	publishCommitEvidenceRecord(t, leader, name, 0, nodes...)
	require.NoError(t, dh.RollSegmentAt(1))
	publishCommitEvidenceRecord(t, leader, name, 1, nodes...)
	before, err := leader.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, uint64(0), before.Boundary.Start)
	require.Equal(t, uint64(2), before.Boundary.End)

	dh.SetRetentionPolicy(-1, 1)
	dh.EnforceRetention(leader.config)
	require.Equal(t, uint64(1), leaderPartition.GetFirstOffset(), "retention must remove the first segment")
	require.Equal(t, uint64(0), candidatePartition.GetFirstOffset(), "followers retain their original segment layout")
	require.Equal(t, uint64(2), leaderPartition.GetHWM())
	publishCommitEvidenceRecord(t, leader, name, 2, nodes...)
	require.NoError(t, dh.RollSegmentAt(3))

	response = nodes[0].handler.HandleCommand("ELECT_LEADER topic="+name+" partition=0 broker="+candidate.id, controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	require.Eventually(t, func() bool {
		for _, node := range nodes {
			meta, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || meta.Leader != candidate.id {
				return false
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)
	publishCommitEvidenceRecord(t, candidate, name, 3, nodes...)

	// Now only a follower deletes another segment. The leader can learn the
	// new start from its witness response without failing the producer ACK.
	dh.EnforceRetention(leader.config)
	require.Equal(t, uint64(3), leaderPartition.GetFirstOffset())
	require.Equal(t, uint64(0), candidatePartition.GetFirstOffset())
	publishCommitEvidenceRecord(t, candidate, name, 4, nodes...)

	retained, err := candidatePartition.ReadMessages(1, 4)
	require.NoError(t, err)
	require.Len(t, retained, 4)
	for i, record := range retained {
		offset := i + 1
		require.EqualValues(t, offset, record.Offset)
		require.Equal(t, fmt.Sprintf("receipt-record-%02d", offset), record.Payload)
	}
	for _, node := range nodes {
		saved, err := node.raft.GetFSM().ReadLocalCommitEvidence(key)
		require.NoError(t, err)
		require.Equal(t, uint64(3), saved.Boundary.Start)
		require.Equal(t, uint64(5), saved.Boundary.End)
	}
	for _, node := range nodes {
		require.NoError(t, node.stop())
		assertPartitionLocalRaftLog(t, node.config.LogDir, name, 0)
	}
}

func TestClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t *testing.T) {
	for _, syncData := range []bool{true, false} {
		t.Run(fmt.Sprintf("sync_data=%t", syncData), func(t *testing.T) {
			testClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t, syncData)
		})
	}
}

func startCommitEvidenceTestCluster(t *testing.T, syncData bool) []*commitEvidenceTestNode {
	t.Helper()
	commandPort := reserveCommitEvidencePort(t, "127.0.0.21")
	discoveryPort := reserveCommitEvidencePort(t, "127.0.0.21")
	nodes := make([]*commitEvidenceTestNode, 3)
	for index := range nodes {
		cfg := config.DefaultConfig()
		cfg.LogDir = filepath.Join(t.TempDir(), "broker")
		cfg.AdvertisedHost = fmt.Sprintf("127.0.0.%d", 21+index)
		cfg.RaftPort = reserveCommitEvidencePort(t, "127.0.0.1")
		cfg.BrokerPort = commandPort
		cfg.InternalBrokerPort = commandPort
		cfg.DiscoveryPort = discoveryPort
		cfg.InternalAuthToken = "commit-evidence-test-token"
		cfg.EnabledDistribution = true
		cfg.FlushSyncOnAck = syncData
		cfg.PartitionLocalCommits = true
		cfg.DiskMinFreeBytes = 1
		cfg.DiskMinFreePercent = 0.001
		cfg.IndexSize = 1 << 20
		cfg.BootstrapCluster, cfg.BootstrapSoleVoter = index == 0, index == 0
		nodes[index] = startCommitEvidenceTestNode(t, cfg, fmt.Sprintf("receipt-broker-%d", index))
		if index == 0 {
			require.Eventually(t, nodes[0].raft.IsLeader, 10*time.Second, 10*time.Millisecond)
		} else {
			require.NoError(t, nodes[0].raft.AddVoter(nodes[index].id, fmt.Sprintf("%s:%d", cfg.AdvertisedHost, cfg.RaftPort)))
		}
		registerCommitEvidenceTestNode(t, nodes[0], nodes[index])
	}
	awaitCommitEvidenceRegistrations(t, nodes)
	return nodes
}

func testClusterCommitEvidenceSurvivesRestartAndLeaderReplacement(t *testing.T, syncData bool) {
	t.Helper()
	const name = "receipt-events"
	const numRecords = 8
	nodes := startCommitEvidenceTestCluster(t, syncData)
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

	publish := func(node *commitEvidenceTestNode, index int, live ...*commitEvidenceTestNode) {
		t.Helper()
		publishCommitEvidenceRecord(t, node, name, index, live...)
	}
	for i := 0; i < numRecords; i++ {
		publish(active, i, nodes...)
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
	activePartition, err := active.handler.TopicManager.GetTopic(name).GetPartition(0)
	require.NoError(t, err)
	verified, err := active.raft.GetFSM().VerifyLocalCommitEvidence(context.Background(), name, activePartition)
	require.NoError(t, err)
	require.Equal(t, uint64(numRecords), verified.Boundary.End, "verification returns the durable cut rather than the activation watermark")

	candidatePartition, err := candidate.handler.TopicManager.GetTopic(name).GetPartition(0)
	require.NoError(t, err)
	stale, _, err := partitioncommit.ReadAppendedBoundary(context.Background(), candidatePartition, candidatePartition.GetFirstOffset(), uint64(numRecords-1))
	require.NoError(t, err)
	_, err = candidate.raft.GetFSM().RecordCommitEvidence(context.Background(), name, candidatePartition, partitioncommit.WitnessRequest{
		Topic: name, Partition: key, Leader: active.id, LocalCommit: true, RequireExact: true,
		Target:   partitioncommit.Replica{ID: candidate.id, Incarnation: candidate.handler.Cluster.BrokerIncarnationID()},
		Evidence: partitioncommit.Evidence{Generation: oldWitness.Generation, Boundary: stale},
	})
	require.ErrorIs(t, err, partitioncommit.ErrRegression, "a larger receipt cannot certify a lower recovery cut")
	retained, err := candidate.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, oldWitness, retained)
	metaBeforeRestart, _ := active.raft.GetFSM().GetLeaderElectionState(name, 0)
	pending := activePartition.MarkUncertainPartitionCommit(topic.UncertainPartitionCommit{
		Cause: partitioncommit.ErrCommitUncertain, Leader: active.id, LeaderEpoch: metaBeforeRestart.LeaderEpoch,
		LifecycleEpoch: metaBeforeRestart.LifecycleEpoch, PartitionCount: metaBeforeRestart.PartitionCount, TargetHWM: uint64(numRecords),
	})
	require.ErrorIs(t, pending.Cause, partitioncommit.ErrCommitUncertain)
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
	switchPeers := []*commitEvidenceTestNode{restarted}
	for _, node := range nodes {
		if node != candidate {
			switchPeers = append(switchPeers, node)
		}
	}
	awaitCommitEvidenceRegistrations(t, switchPeers)
	metaAfterRestart, _ := active.raft.GetFSM().GetLeaderElectionState(name, 0)
	require.Equal(t, metaBeforeRestart.LeaderEpoch, metaAfterRestart.LeaderEpoch)
	require.Greater(t, metaAfterRestart.ISRRevision, metaBeforeRestart.ISRRevision)
	browseCommitEvidenceTestNode(t, active, name, numRecords)
	require.NoError(t, activePartition.RecoveryError(), "the same leader clears an exact cut only after the changed ISR certifies it")
	require.Equal(t, uint64(numRecords), activePartition.NextOffset())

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
	awaitCommitEvidenceRegistrations(t, switchPeers)
	publish(restarted, numRecords, switchPeers...)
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
	var failoverPeers []*commitEvidenceTestNode
	for _, node := range nodes {
		if node != candidate {
			failoverPeers = append(failoverPeers, node)
		}
	}
	publish(survivingLeader, numRecords+1, failoverPeers...)
	browseCommitEvidenceTestNode(t, survivingLeader, name, numRecords+2)

	// The failed leader can reopen its own acknowledged prefix after it
	// was excluded from the ISR. Reopening does not readmit it to the ISR.
	reopenedOldLeader := startCommitEvidenceTestNode(t, restarted.config, restarted.id)
	oldEvidence, err := reopenedOldLeader.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, uint64(numRecords+1), oldEvidence.Boundary.End)
	// The restarted follower must receive the committed failover metadata
	// before its local FSM can project the receipt through that membership.
	require.Eventually(t, func() bool {
		meta := reopenedOldLeader.raft.GetFSM().GetPartitionMetadata(name + "-0")
		if meta == nil || !meta.LocalCommit || !meta.CommittedHWMKnown || meta.CommittedHWM != numRecords+1 {
			return false
		}
		for _, broker := range meta.ISR {
			if broker == reopenedOldLeader.id {
				return false
			}
		}
		return meta.Leader == survivingLeader.id
	}, 10*time.Second, 25*time.Millisecond)
	require.NoError(t, reopenedOldLeader.stop())
	var survivors []*commitEvidenceTestNode
	for _, node := range nodes {
		if node != candidate {
			survivors = append(survivors, node)
		}
		require.NoError(t, node.stop())
	}
	// Reopen the surviving quorum together on the same volumes. This forces
	// recovery to rebuild HWM using the journals while Raft still has HWM zero.
	var restartedQuorum sync.WaitGroup
	for index, node := range survivors {
		restartedQuorum.Go(func() {
			survivors[index] = startCommitEvidenceTestNode(t, node.config, node.id)
		})
	}
	restartedQuorum.Wait()
	var metadataLeader *commitEvidenceTestNode
	require.Eventually(t, func() bool {
		for _, node := range survivors {
			if node.raft.IsLeader() {
				metadataLeader = node
				return true
			}
		}
		return false
	}, 10*time.Second, 25*time.Millisecond)
	for _, node := range survivors {
		registerCommitEvidenceTestNode(t, metadataLeader, node)
	}
	awaitCommitEvidenceRegistrations(t, survivors)
	var recovered *commitEvidenceTestNode
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, node := range survivors {
			for _, peer := range survivors {
				node.raft.GetISRManager().UpdateHeartbeat(peer.id)
			}
		}
		for _, node := range survivors {
			meta := node.raft.GetFSM().GetPartitionMetadata(name + "-0")
			require.NotNil(c, meta, node.id)
			require.True(c, meta.LocalCommit && meta.CommittedHWMKnown, "%s: %+v", node.id, meta)
			require.EqualValues(c, numRecords+2, meta.CommittedHWM, "%s: %+v", node.id, meta)
			require.Len(c, meta.ISR, len(survivors), "%s: %+v", node.id, meta)
			if meta.Leader == node.id {
				recovered = node
			}
		}
		require.NotNil(c, recovered)
	}, 15*time.Second, 25*time.Millisecond)
	browseCommitEvidenceTestNode(t, recovered, name, numRecords+2)
	publish(recovered, numRecords+2, survivors...)
	browseCommitEvidenceTestNode(t, recovered, name, numRecords+3)
	returning := startCommitEvidenceTestNode(t, restarted.config, restarted.id)
	registerCommitEvidenceTestNode(t, metadataLeader, returning)
	live := append(survivors, returning)
	awaitCommitEvidenceRegistrations(t, live)
	before, _ := recovered.raft.GetFSM().GetLeaderElectionState(name, 0)
	require.NotNil(t, before)
	require.NotContains(t, before.ISR, returning.id)

	claim := fsm.PartitionLocalReadmission{
		Topic: name, HWM: numRecords + 3, Generation: fsm.PartitionCommitGeneration(before),
		Target: partitioncommit.Replica{ID: returning.id, Incarnation: restarted.handler.Cluster.BrokerIncarnationID()},
	}
	submitClaim := func() string {
		payload, err := json.Marshal(claim)
		require.NoError(t, err)
		return recovered.handler.HandleCommand("PARTITION_LOCAL_READMIT internal_token="+recovered.config.InternalAuthToken+" payload="+string(payload),
			controller.NewInternalClientContext("", 0))
	}
	require.Contains(t, submitClaim(), "partition_readmission_failed", "the old process cannot rejoin")
	claim.Target.Incarnation = returning.handler.Cluster.BrokerIncarnationID()
	claim.HWM--
	require.Contains(t, submitClaim(), "boundary changed", "the old catch-up cut cannot change the ISR")
	afterRejected, _ := recovered.raft.GetFSM().GetLeaderElectionState(name, 0)
	require.Equal(t, before.ISRRevision, afterRejected.ISRRevision)

	fetcher := &countedReadmissionFetch{client: clusterclient.NewSecureTCPClusterClient(returning.config.InternalAuthToken, nil)}
	staged := make(chan struct{}, 1)
	returning.handler.Cluster.StartReplicaCatchupVerified(t.Context(), fetcher, func(ctx context.Context, request fsm.ReplicaCatchupRequest, batch fsm.ReplicaCatchupBatch) (*topic.ReplicaCatchupWitness, error) {
		witness, err := returning.handler.ApplyReplicaCatchupVerified(ctx, request, batch)
		if err != nil || !request.LocalCommit || !batch.Verified {
			return witness, err
		}
		select {
		case staged <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	select {
	case <-staged:
	case <-time.After(12 * time.Second):
		t.Fatal("returning broker did not stage its verified cut")
	}
	stagedEvidence, err := returning.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, uint64(numRecords+3), stagedEvidence.Boundary.End)
	require.NoError(t, returning.stop())
	returning = startCommitEvidenceTestNode(t, restarted.config, restarted.id)
	registerCommitEvidenceTestNode(t, metadataLeader, returning)
	live = append(survivors, returning)
	awaitCommitEvidenceRegistrations(t, live)
	stillOutside, _ := returning.raft.GetFSM().GetLeaderElectionState(name, 0)
	require.NotNil(t, stillOutside)
	require.NotContains(t, stillOutside.ISR, returning.id)
	resumedEvidence, err := returning.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, stagedEvidence, resumedEvidence)
	returning.handler.Cluster.StartReplicaCatchupVerified(t.Context(), fetcher, returning.handler.ApplyReplicaCatchupVerified)
	require.Eventually(t, func() bool {
		for _, node := range live {
			for _, peer := range live {
				node.raft.GetISRManager().UpdateHeartbeat(peer.id)
			}
			meta, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || meta.ISRRevision <= before.ISRRevision || len(meta.ISR) != 3 {
				return false
			}
		}
		return true
	}, 14*time.Second, 25*time.Millisecond)
	receipt, err := returning.raft.GetFSM().ReadLocalCommitEvidence(key)
	require.NoError(t, err)
	require.Equal(t, uint64(numRecords+3), receipt.Boundary.End)
	require.Equal(t, int64(2), fetcher.records.Load(), "recovery transfers only records ACKed while the broker was offline")
	require.Positive(t, fetcher.bytes.Load())

	response = metadataLeader.handler.HandleCommand("ELECT_LEADER topic="+name+" partition=0 broker="+returning.id, controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	require.Eventually(t, func() bool {
		for _, node := range live {
			meta, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if meta == nil || meta.Leader != returning.id {
				return false
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)
	browseCommitEvidenceTestNode(t, returning, name, numRecords+3)
	publish(returning, numRecords+3, live...)
	browseCommitEvidenceTestNode(t, returning, name, numRecords+4)
	live = recoverInterruptedPartitionCommit(t, name, key, numRecords+4, returning, metadataLeader, live, publish)
	for _, node := range live {
		require.NoError(t, node.stop())
		assertPartitionLocalRaftLog(t, node.config.LogDir, name, 1)
	}
	t.Logf("verified %d ACKed offsets and payloads after restart, ISR readmission and promotion with no Raft batch commits; recovery copied %d records in %d encoded bytes",
		numRecords+4, fetcher.records.Load(), fetcher.bytes.Load())
}

// Simulate an interrupted witness install after all replicas appended the
// record. Two replicas then lose the unacknowledged suffix before certification.
func recoverInterruptedPartitionCommit(t *testing.T, name string, key partitioncommit.Partition, count int, oldLeader, metadataLeader *commitEvidenceTestNode, nodes []*commitEvidenceTestNode,
	publish func(*commitEvidenceTestNode, int, ...*commitEvidenceTestNode)) []*commitEvidenceTestNode {
	t.Helper()
	var successor, lagging *commitEvidenceTestNode
	for _, node := range nodes {
		if node != oldLeader && node != metadataLeader {
			lagging = node
		}
	}
	for _, node := range nodes {
		if node != oldLeader && node != lagging {
			successor = node
		}
	}
	require.NotNil(t, lagging)
	require.NotNil(t, successor)
	partition := func(node *commitEvidenceTestNode) *topic.Partition {
		t.Helper()
		p, err := node.handler.TopicManager.GetTopic(name).GetPartition(0)
		require.NoError(t, err)
		return p
	}
	state := oldLeader.raft.GetFSM()
	meta, _ := state.GetLeaderElectionState(name, 0)
	end := uint64(count)
	record := types.Message{Topic: name, Offset: end, Payload: fmt.Sprintf("receipt-record-%02d", count),
		ProducerID: "evidence", Epoch: 1, SeqNum: end + 1, LeaderEpoch: int64(meta.LeaderEpoch), AppendTimeMS: time.Now().UnixMilli()}
	for _, node := range nodes {
		require.NoError(t, partition(node).ReplicaAppend([]types.Message{record}))
	}
	cut, _, err := partitioncommit.ReadAppendedBoundary(t.Context(), partition(oldLeader), 0, end+1)
	require.NoError(t, err)
	_, err = state.RecordCommitEvidence(t.Context(), name, partition(oldLeader), partitioncommit.WitnessRequest{
		Topic: name, Partition: key, Leader: oldLeader.id, LocalCommit: true,
		Target:   partitioncommit.Replica{ID: oldLeader.id, Incarnation: oldLeader.handler.Cluster.BrokerIncarnationID()},
		Evidence: partitioncommit.Evidence{Generation: fsm.PartitionCommitGeneration(meta), Boundary: cut},
	})
	require.NoError(t, err)
	for _, node := range []*commitEvidenceTestNode{successor, lagging} {
		require.NoError(t, partition(node).TruncateReplicaTail(end))
		witness, err := node.raft.GetFSM().ReadLocalCommitEvidence(key)
		require.NoError(t, err)
		require.Equal(t, end, witness.Boundary.End)
	}
	require.NoError(t, lagging.stop())
	restarted := startCommitEvidenceTestNode(t, lagging.config, lagging.id)
	registerCommitEvidenceTestNode(t, metadataLeader, restarted)
	live := []*commitEvidenceTestNode{oldLeader, successor, restarted}
	awaitCommitEvidenceRegistrations(t, live)
	m, _ := state.GetLeaderElectionState(name, 0)
	require.Contains(t, m.ISR, restarted.id)
	require.Equal(t, end, partition(restarted).NextOffset())
	response := metadataLeader.handler.HandleCommand("ELECT_LEADER topic="+name+" partition=0 broker="+successor.id, controller.NewClientContext("", 0))
	require.True(t, strings.HasPrefix(response, "OK"), response)
	require.Eventually(t, func() bool {
		for _, node := range live {
			view, _ := node.raft.GetFSM().GetLeaderElectionState(name, 0)
			if view == nil || view.Leader != successor.id || len(view.ISR) != 3 {
				return false
			}
		}
		return true
	}, 10*time.Second, 25*time.Millisecond)
	before := partitionCommitRecoveryWork(t)
	began := time.Now()
	browseCommitEvidenceTestNode(t, successor, name, count+1)
	for _, node := range live {
		witness, err := node.raft.GetFSM().ReadLocalCommitEvidence(key)
		require.NoError(t, err)
		require.Equal(t, cut, witness.Boundary)
		require.Equal(t, end+1, partition(node).NextOffset())
	}
	work := partitionCommitRecoveryWork(t)
	frames := work["decoded_frames"] - before["decoded_frames"]
	encoded := work["transfer_bytes"] - before["transfer_bytes"]
	hashed := work["canonical_hash_bytes"] - before["canonical_hash_bytes"]
	require.EqualValues(t, 2, frames, "pull and push each transfer only the single missing record")
	require.Positive(t, encoded)
	t.Logf("partition recovery in %s: %.0f records, %.0f JSON transfer bytes, %.0f canonical bytes hashed",
		time.Since(began), frames, encoded, hashed)
	publish(successor, count+1, live...)
	browseCommitEvidenceTestNode(t, successor, name, count+2)
	return live
}

func partitionCommitRecoveryWork(t *testing.T) map[string]float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	work := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "cursus_recovery_work_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			var stage, unit string
			for _, label := range metric.GetLabel() {
				switch label.GetName() {
				case "stage":
					stage = label.GetValue()
				case "unit":
					unit = label.GetValue()
				}
			}
			if stage == "partition_commit" {
				work[unit] = metric.GetCounter().GetValue()
			}
		}
	}
	return work
}

type countedReadmissionFetch struct {
	client  *clusterclient.TCPClusterClient
	records atomic.Int64
	bytes   atomic.Int64
}

func (f *countedReadmissionFetch) FetchReplicaCatchup(ctx context.Context, addr string, port int, request fsm.ReplicaCatchupRequest) (fsm.ReplicaCatchupBatch, error) {
	batch, err := f.client.FetchReplicaCatchup(ctx, addr, port, request)
	if err == nil {
		f.records.Add(int64(len(batch.Messages)))
		if data, encodeErr := json.Marshal(batch); encodeErr == nil {
			f.bytes.Add(int64(len(data)))
		}
	}
	return batch, err
}

func assertPartitionLocalRaftLog(t *testing.T, logDir, topicName string, expectedReadmissions int) {
	t.Helper()
	store, err := raftboltdb.NewBoltStore(filepath.Join(logDir, "raft", "raft.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	first, err := store.FirstIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(1), first, "retain the full Raft log in this fixture")
	last, err := store.LastIndex()
	require.NoError(t, err)
	activations, readmissions := 0, 0
	for index := first; index != 0 && index <= last; index++ {
		var entry raft.Log
		require.NoError(t, store.GetLog(index, &entry))
		prefix, payload, found := strings.Cut(string(entry.Data), ":")
		if !found || (prefix != "PARTITION_COMMIT" && prefix != "PARTITION_LOCAL_COMMIT_ACTIVATE" && prefix != "PARTITION_LOCAL_ISR_READMIT") {
			continue
		}
		var command struct{ Topic string }
		require.NoError(t, json.Unmarshal([]byte(payload), &command))
		if command.Topic != topicName {
			continue
		}
		require.NotEqual(t, "PARTITION_COMMIT", prefix, "batch HWM entered metadata Raft at index %d", index)
		switch prefix {
		case "PARTITION_LOCAL_COMMIT_ACTIVATE":
			activations++
		case "PARTITION_LOCAL_ISR_READMIT":
			readmissions++
		}
	}
	require.Equal(t, expectedReadmissions, readmissions, "only verified readmissions reach Raft")
	require.Equal(t, 1, activations, "only one authority change belongs in the metadata Raft log")
}
