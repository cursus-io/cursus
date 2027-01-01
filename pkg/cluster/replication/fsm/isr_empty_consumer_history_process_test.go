package fsm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/stretchr/testify/require"
)

// Stage the incident's committed cut in three brand-new test volumes. The
// actual broker processes must elect a Raft leader, activate recovery, certify
// the data and recover ISR using their normal networking and storage paths.
func TestStageConsumerEmptyISRProcessFixture(t *testing.T) {
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_PROCESS_FIXTURE") != "1" {
		t.Skip("requires the isolated process-test volume mounts")
	}
	const root = "/fixture"
	ends := []uint64{0, 0, 45, 155}
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE") == "1" {
		ends = []uint64{0, 0, 45608, 155916}
	}
	var configuration raft.Configuration
	for i := 1; i <= processBrokerCount(); i++ {
		configuration.Servers = append(configuration.Servers, raft.Server{
			ID: raft.ServerID(fmt.Sprintf("broker-%d-9000", i)), Address: raft.ServerAddress(fmt.Sprintf("broker-%d:9001", i)), Suffrage: raft.Voter,
		})
	}
	var snapshot raft.FSMSnapshot
	for i, server := range configuration.Servers {
		dir := filepath.Join(root, fmt.Sprintf("broker-%d", i+1))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Empty(t, entries, "refuse to modify a nonempty fixture volume")
		var lag uint64
		if i == 1 {
			lag = 7
		}
		assigned := make([]bool, len(ends))
		for partition := range ends {
			assigned[partition] = slices.Contains(processFixtureReplicas(partition), string(server.ID))
		}
		fixture := consumerEmptyISRReplicaAt(t, dir, i%3, ends, lag, consumerEmptyISRHealthy, assigned)
		f := fixture.state
		f.consumerEmptyISRActivated = false
		f.applied = 1
		f.brokers = make(map[string]*BrokerInfo)
		for _, member := range configuration.Servers {
			id := string(member.ID)
			f.brokers[id] = &BrokerInfo{
				ID: id, Addr: string(member.Address), Status: "active",
				IncarnationID: id + "-fixture", IncarnationEpoch: 1,
				LifecycleProtocol: BrokerProtocolVersionCurrent, RecoveryProtocol: RecoveryProtocolVersionCurrent,
			}
		}
		for partition := range ends {
			meta := f.partitionMetadata[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition)]
			replicas := processFixtureReplicas(partition)
			meta.Replicas = replicas
			meta.Leader = replicas[2]
			if len(meta.ISR) != 0 {
				meta.ISR = replicas
			}
		}
		replicas := processFixtureReplicas(0)
		definition := topic.DefaultDefinition("orders", nil)
		definition.Partitions, definition.ReplicationFactor = 1, 3
		f.topicState[definition.Name] = &definition
		f.partitionMetadata["orders-0"] = &PartitionMetadata{
			Leader: replicas[2], Replicas: replicas, ISR: replicas, LeaderEpoch: 7,
			LifecycleEpoch: definition.LifecycleEpoch, PartitionCount: 1, CommittedHWMKnown: true,
		}
		if i == 0 {
			snapshot, err = f.Snapshot()
			require.NoError(t, err)
			defer snapshot.Release()
			for partition, end := range ends {
				t.Logf("%s partition=%d committed_hwm=%d original_digest=%s", config.ConsumerOffsetsTopicName, partition, end, fixture.original[partition])
			}
		}
		raftDir := filepath.Join(dir, "raft")
		require.NoError(t, os.MkdirAll(raftDir, 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(raftDir, ".cursus-raft-format"), []byte("16\n"), 0o600))
		store, err := raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.db"))
		require.NoError(t, err)
		snapshots, err := raft.NewFileSnapshotStore(raftDir, 3, io.Discard)
		require.NoError(t, err)
		cfg := raft.DefaultConfig()
		cfg.LocalID = server.ID
		_, transport := raft.NewInmemTransport(server.Address)
		require.NoError(t, raft.BootstrapCluster(cfg, store, store, snapshots, transport, configuration))
		sink, err := snapshots.Create(1, 1, 1, configuration, 1, transport)
		require.NoError(t, err)
		require.NoError(t, snapshot.Persist(sink))
		require.NoError(t, transport.Close())
		require.NoError(t, store.Close())
	}
}

func processBrokerCount() int {
	if os.Getenv("CURSUS_PROCESS_DISTRIBUTED") == "1" {
		return 6
	}
	return 3
}

func processFixtureReplicas(partition int) []string {
	first := 1
	if processBrokerCount() == 6 && partition%2 == 1 {
		first = 4
	}
	return []string{fmt.Sprintf("broker-%d-9000", first), fmt.Sprintf("broker-%d-9000", first+1), fmt.Sprintf("broker-%d-9000", first+2)}
}

func processFixtureAddresses() []string {
	addrs := make([]string, processBrokerCount())
	for i := range addrs {
		addrs[i] = fmt.Sprintf("broker-%d:9000", i+1)
	}
	return addrs
}

func processFixtureEnds() []uint64 {
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE") == "1" {
		return []uint64{0, 0, 45608, 155916}
	}
	return []uint64{0, 0, 45, 155}
}

// Runs in a separate client container connected only to the fixture network.
func TestVerifyConsumerEmptyISRProcessNetwork(t *testing.T) {
	phase := os.Getenv("CURSUS_PROCESS_VERIFY_PHASE")
	if phase == "" {
		t.Skip("requires the isolated broker process network")
	}
	require.Contains(t, []string{"initial", "write", "restart"}, phase)
	ends := processFixtureEnds()
	addrs := processFixtureAddresses()
	httpClient := &http.Client{Timeout: 2 * time.Second}
	var expectedCut map[string]uint64
	if phase == "restart" {
		require.NoError(t, json.Unmarshal([]byte(os.Getenv("CURSUS_PROCESS_EXPECTED_CUT")), &expectedCut))
		require.NotEmpty(t, expectedCut)
	}
	readStatus := func(host string) (map[string]uint64, error) {
		response, err := httpClient.Get("http://" + host + ":9080/ready")
		if err != nil {
			return nil, err
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%s is not ready", host)
		}
		client := e2e.NewBrokerClient([]string{host + ":9000"})
		defer client.Close()
		result, err := client.SendCommand("admin", "CLUSTER_STATUS", 3*time.Second)
		if err != nil {
			return nil, err
		}
		var status struct {
			BrokerCount int `json:"broker_count"`
			Partitions  []struct {
				Key string   `json:"key"`
				ISR []string `json:"isr"`
				HWM uint64   `json:"committed_hwm"`
			} `json:"partitions"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(result, "OK cluster=")), &status); err != nil {
			return nil, err
		}
		if status.BrokerCount != processBrokerCount() || len(status.Partitions) != 5 {
			return nil, fmt.Errorf("unexpected topology brokers=%d partitions=%d", status.BrokerCount, len(status.Partitions))
		}
		cut := make(map[string]uint64)
		for _, p := range status.Partitions {
			if len(p.ISR) != 3 {
				return nil, fmt.Errorf("%s ISR=%v", p.Key, p.ISR)
			}
			cut[p.Key] = p.HWM
		}
		return cut, nil
	}
	var cut map[string]uint64
	waitFull := func(exact bool) {
		t.Helper()
		require.Eventually(t, func() bool {
			for i := 1; i <= processBrokerCount(); i++ {
				host := fmt.Sprintf("broker-%d", i)
				observed, err := readStatus(host)
				if err != nil {
					return false
				}
				for partition, end := range ends {
					hwm := observed[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition)]
					if hwm < end || exact && hwm != end {
						return false
					}
				}
				if phase == "restart" && !maps.Equal(observed, expectedCut) {
					return false
				}
				if i == 1 {
					cut = observed
				} else if !maps.Equal(cut, observed) {
					return false
				}
			}
			return true
		}, 10*time.Minute, 500*time.Millisecond, "all actual brokers must return to full ISR and preserve the committed cut")
		t.Logf("full ISR cut=%v", cut)
	}
	waitFull(phase != "restart")
	client := e2e.NewBrokerClient(addrs)
	defer client.Close()
	for _, partition := range []int{2, 3} {
		for group, expected := range map[string]uint64{
			fmt.Sprintf("group-%d", partition):         ends[partition] - 1,
			fmt.Sprintf("transactional-%d", partition): 42,
		} {
			offset, err := client.FetchCommittedOffset("orders", 0, group)
			require.NoError(t, err, group)
			require.Equal(t, expected, offset, group)
		}
		_, err := client.GetConsumerGroupStatus(fmt.Sprintf("deleted-%d", partition))
		var rejected *wire.BrokerError
		require.ErrorAs(t, err, &rejected)
		require.Equal(t, "group_status_failed", rejected.Code)
		require.Contains(t, rejected.Fields["reason"], "not found")
	}
	if phase == "write" {
		require.NoError(t, client.PublishIdempotentToPartition("orders", "process-recovery-producer", 0, 1, 1, "process-recovery-acknowledged", "all", true))
		const group = "process-post-recovery"
		generation, member, err := client.JoinGroup("orders", group)
		require.NoError(t, err)
		_, err = client.SyncGroup("orders", group, generation, member)
		require.NoError(t, err)
		require.NoError(t, client.CommitOffset("orders", 0, group, 1))
		_, err = client.SendCommand("admin", fmt.Sprintf("LEAVE_GROUP topic=orders group=%s member=%s generation=%d", group, member, generation), 5*time.Second)
		require.NoError(t, err)
		expectedCut = map[string]uint64{"orders-0": 1}
		waitFull(false)
	}
	if phase != "initial" {
		offset, err := client.FetchCommittedOffset("orders", 0, "process-post-recovery")
		require.NoError(t, err)
		require.Equal(t, uint64(1), offset)
		if phase == "restart" {
			require.Equal(t, expectedCut["orders-0"], cut["orders-0"])
		} else {
			require.Equal(t, uint64(1), cut["orders-0"])
		}
	}
	if phase == "restart" && os.Getenv("CURSUS_PROCESS_VERIFY_HANDOFF") == "1" {
		got, err := client.FetchCommittedOffset("orders", 0, processHandoffGroup(t))
		require.NoError(t, err)
		expected := uint64(24)
		if raw := os.Getenv("CURSUS_PROCESS_HANDOFF_OFFSET"); raw != "" {
			expected, err = strconv.ParseUint(raw, 10, 64)
			require.NoError(t, err)
		}
		require.Equal(t, expected, got)
	}
	encoded, err := json.Marshal(cut)
	require.NoError(t, err)
	t.Logf("PROCESS_CUT=%s", encoded)
}

// Verify the original bytes and the acknowledged normal record independently
// from the stopped process volumes. All reads are bounded by the recorded cut.
func TestVerifyConsumerEmptyISRProcessStorage(t *testing.T) {
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_PROCESS_STORAGE") != "1" {
		t.Skip("requires stopped fixture volumes")
	}
	ends := processFixtureEnds()
	var expectedCut map[string]uint64
	if encoded := os.Getenv("CURSUS_PROCESS_EXPECTED_CUT"); encoded != "" {
		require.NoError(t, json.Unmarshal([]byte(encoded), &expectedCut))
	}
	fullDigests := make(map[int]string)
	for i := 1; i <= processBrokerCount(); i++ {
		cfg := config.DefaultConfig()
		cfg.LogDir = filepath.Join("/fixture", fmt.Sprintf("broker-%d", i))
		dm := disk.NewDiskManager(cfg)
		for _, partition := range []int{2, 3} {
			if !slices.Contains(processFixtureReplicas(partition), fmt.Sprintf("broker-%d-9000", i)) {
				continue
			}
			_, hashes := consumerEmptyISRRecords(t, partition, ends[partition], false)
			expected := consumerEmptyISRExpectedHistory(t, hashes)
			storage, err := dm.GetHandlerWithPolicy(config.ConsumerOffsetsTopicName, partition, config.CleanupPolicyCompact, 0, 0)
			require.NoError(t, err)
			actual, _, err := storage.(*disk.DiskHandler).ConsumerHistoryPrefixDigest(context.Background(), 0, ends[partition])
			require.NoError(t, err)
			require.Equal(t, expected, actual, "broker=%d partition=%d", i, partition)
			if cut, ok := expectedCut[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition)]; ok {
				digest, _, err := storage.(*disk.DiskHandler).ConsumerHistoryPrefixDigest(t.Context(), 0, cut)
				require.NoError(t, err)
				if _, exists := fullDigests[partition]; !exists {
					fullDigests[partition] = digest
				} else {
					require.Equal(t, fullDigests[partition], digest, "broker=%d full committed cut partition=%d", i, partition)
				}
			}
		}
		if i <= 3 {
			storage, err := dm.GetHandler("orders", 0)
			require.NoError(t, err)
			end := expectedCut["orders-0"]
			if end == 0 {
				end = 1
			}
			page, err := storage.(*disk.DiskHandler).ReadRetainedPage(context.Background(), 0, end, 100, 1<<20)
			require.NoError(t, err)
			require.Len(t, page.Messages, int(end))
			require.Equal(t, "process-recovery-acknowledged", page.Messages[0].Payload)
			require.Equal(t, "process-recovery-producer", page.Messages[0].ProducerID)
			require.Equal(t, uint64(1), page.Messages[0].SeqNum)
			for i, message := range page.Messages[1:] {
				require.Equal(t, "synthetic", message.Payload)
				require.Equal(t, "process-handoff-producer", message.ProducerID)
				require.Equal(t, uint64(i+1), message.SeqNum)
			}
		}
		dm.CloseAllHandlers()
	}
}

// Compare ordinary publishes and consumer commits after activation on the
// same healthy real-process fixture, with the storage tracer disabled.
func TestConsumerEmptyISRProcessSteadyPerformance(t *testing.T) {
	label := os.Getenv("CURSUS_PROCESS_STEADY_LABEL")
	if label == "" {
		t.Skip("requires a healthy isolated broker process cluster")
	}
	addrs := []string{"broker-1:9000", "broker-2:9000", "broker-3:9000"}
	client := e2e.NewBrokerClient(addrs)
	defer client.Close()
	// Every trial uses the same topic and group names. Otherwise placement
	// and coordinator hashing can change the network path between binaries.
	const name = "steady-orders"
	response, err := client.SendCommand("admin", "CREATE topic="+name+" partitions=1 replication_factor=3 min_in_sync_replicas=2 idempotent=true", 10*time.Second)
	require.NoError(t, err, response)
	require.True(t, strings.HasPrefix(response, "OK"), response)
	httpClient := &http.Client{Timeout: 2 * time.Second}
	require.Eventually(t, func() bool {
		for i := 1; i <= 3; i++ {
			r, err := httpClient.Get(fmt.Sprintf("http://broker-%d:9080/ready", i))
			if err != nil {
				return false
			}
			_ = r.Body.Close()
			if r.StatusCode != http.StatusOK {
				return false
			}
		}
		return true
	}, time.Minute, 250*time.Millisecond)
	publishClient, leaderID := processSteadyPublishRoute(t, client, addrs, name)
	defer publishClient.Close()
	result, err := client.SendCommand("admin", "LIST_CLUSTER", 5*time.Second)
	require.NoError(t, err)
	var brokers []*BrokerInfo
	require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(result, "OK brokers=")), &brokers))
	require.Len(t, brokers, 3)
	require.NotEmpty(t, brokers[0].IncarnationID)
	idleStart, err := processSteadyCost(httpClient)
	require.NoError(t, err)
	idleStarted := time.Now()
	time.Sleep(5 * time.Second)
	idleEnd, err := processSteadyCost(httpClient)
	require.NoError(t, err)
	t.Logf("PROCESS_IDLE label=%s elapsed=%s cpu_seconds=%.3f source_records=%.0f removed_records=%.0f rss_bytes=%.0f heap_bytes=%.0f",
		label, time.Since(idleStarted), idleEnd.cpu-idleStart.cpu, idleEnd.records-idleStart.records, idleEnd.removed-idleStart.removed, idleEnd.rss, idleEnd.heap)
	workStarted := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	costCtx, cancelCost := context.WithCancel(t.Context())
	defer cancelCost()
	costDone := make(chan processCost, 1)
	go func() {
		peak := idleEnd
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-costCtx.Done():
				costDone <- peak
				return
			case <-ticker.C:
				sample, err := processSteadyCost(httpClient)
				if err == nil {
					peak.rss = max(peak.rss, sample.rss)
					peak.heap = max(peak.heap, sample.heap)
				}
			}
		}
	}()
	type heartbeatResult struct {
		latencies []time.Duration
		err       error
	}
	done := make(chan heartbeatResult, 1)
	go func() {
		var result heartbeatResult
		defer func() { done <- result }()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				started := time.Now()
				for i := 1; i <= 3; i++ {
					if err := processSteadyHeartbeat(fmt.Sprintf("broker-%d:8000", i), brokers[0]); err != nil {
						result.err = err
						return
					}
				}
				result.latencies = append(result.latencies, time.Since(started))
			}
		}
	}()
	const warmup, measured = 10, 50
	publish := func(i int) {
		t.Helper()
		require.NoError(t, publishClient.PublishIdempotentToPartition(name, "steady-producer", 0, uint64(i+1), 1, strings.Repeat("x", 512), "all", true))
	}
	for i := 0; i < warmup; i++ {
		publish(i)
	}
	started := time.Now()
	for i := warmup; i < warmup+measured; i++ {
		publish(i)
	}
	publishTime := time.Since(started)
	const group = "steady-performance-group"
	generation, member, err := client.JoinGroup(name, group)
	require.NoError(t, err)
	_, err = client.SyncGroup(name, group, generation, member)
	require.NoError(t, err)
	for i := 1; i <= warmup; i++ {
		require.NoError(t, client.CommitOffset(name, 0, group, uint64(i)))
	}
	started = time.Now()
	for i := warmup + 1; i <= warmup+measured; i++ {
		require.NoError(t, client.CommitOffset(name, 0, group, uint64(i)))
	}
	commitTime := time.Since(started)
	cancel()
	heartbeats := <-done
	require.NoError(t, heartbeats.err)
	require.NotEmpty(t, heartbeats.latencies)
	offset, err := client.FetchCommittedOffset(name, 0, group)
	require.NoError(t, err)
	require.Equal(t, uint64(warmup+measured), offset)
	_, err = client.SendCommand("admin", fmt.Sprintf("LEAVE_GROUP topic=%s group=%s member=%s generation=%d", name, group, member, generation), 5*time.Second)
	require.NoError(t, err)
	time.Sleep(3 * time.Second)
	endCost, err := processSteadyCost(httpClient)
	require.NoError(t, err)
	cancelCost()
	peak := <-costDone
	peak.rss, peak.heap = max(peak.rss, endCost.rss), max(peak.heap, endCost.heap)
	t.Logf("PROCESS_COST label=%s elapsed=%s total_cpu_seconds=%.3f peak_rss_bytes=%.0f peak_heap_bytes=%.0f source_records=%.0f source_payload_bytes=%.0f removed_records=%.0f",
		label, time.Since(workStarted), endCost.cpu-idleEnd.cpu, peak.rss, peak.heap, endCost.records-idleEnd.records, endCost.payload-idleEnd.payload, endCost.removed-idleEnd.removed)
	if os.Getenv("CURSUS_PROCESS_COMPACTION_ENABLED") == "1" && os.Getenv("CURSUS_PROCESS_STEADY_ALLOW_QUIET") != "1" {
		require.True(t, endCost.records > idleStart.records || endCost.removed > idleStart.removed, "compaction-on trial must observe source scans or checked publication")
	}
	if os.Getenv("CURSUS_PROCESS_COMPACTION_ENABLED") == "0" {
		require.Zero(t, endCost.records-idleStart.records, "compaction-off control must not certify history")
	}
	slices.Sort(heartbeats.latencies)
	t.Logf("PROCESS_STEADY label=%s publish_records=%d publish_elapsed=%s publish_per_sec=%.2f commit_records=%d commit_elapsed=%s commit_per_sec=%.2f heartbeat_samples=%d heartbeat_p95=%s heartbeat_max=%s",
		label, measured, publishTime, float64(measured)/publishTime.Seconds(), measured, commitTime, float64(measured)/commitTime.Seconds(),
		len(heartbeats.latencies), heartbeats.latencies[(len(heartbeats.latencies)-1)*95/100], heartbeats.latencies[len(heartbeats.latencies)-1])
	require.Less(t, heartbeats.latencies[len(heartbeats.latencies)-1], time.Second)
	// A hidden leadership change would turn the direct measurement into
	// a forwarded request. Discard that comparison instead of mixing paths.
	require.Equal(t, leaderID, processSteadyRaftLeader(t, addrs))
	status, err := soakStatus(client)
	require.NoError(t, err)
	require.Equal(t, leaderID, status[name+"-0"].Leader)
}

// The quiet control uses a direct producer connection to an ordinary
// partition led by the Raft leader. An extra broker-to-broker forwarding hop
// and remote Raft apply otherwise dominate the short per-request sample.
func processSteadyPublishRoute(t *testing.T, control *e2e.BrokerClient, addrs []string, name string) (*e2e.BrokerClient, string) {
	t.Helper()
	leader := processSteadyRaftLeader(t, addrs)
	key := name + "-0"
	var current soakPartition
	require.Eventually(t, func() bool {
		status, err := soakStatus(control)
		current = status[key]
		return err == nil && len(current.ISR) == len(addrs) && slices.Contains(current.ISR, leader)
	}, time.Minute, 250*time.Millisecond)
	if current.Leader != leader {
		response, err := control.SendCommand("admin", fmt.Sprintf("ELECT_LEADER topic=%s partition=0 broker=%s", name, leader), 5*time.Second)
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(response, "OK"), response)
	}
	require.Eventually(t, func() bool {
		status, err := soakStatus(control)
		p := status[key]
		return err == nil && p.Leader == leader && len(p.ISR) == len(addrs)
	}, time.Minute, 250*time.Millisecond)
	for _, addr := range addrs {
		if strings.ReplaceAll(addr, ":", "-") == leader {
			t.Logf("PROCESS_STEADY_ROUTE raft_leader=%s partition_leader=%s client=%s", leader, leader, addr)
			return e2e.NewBrokerClient([]string{addr}), leader
		}
	}
	t.Fatalf("Raft leader %q has no fixture client address", leader)
	return nil, ""
}

func processSteadyRaftLeader(t *testing.T, addrs []string) string {
	t.Helper()
	var leader string
	require.Eventually(t, func() bool {
		for _, addr := range addrs {
			probe := e2e.NewBrokerClient([]string{addr})
			response, err := probe.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
			probe.Close()
			if err != nil {
				continue
			}
			var status struct {
				RaftState string `json:"raft_state"`
			}
			if json.Unmarshal([]byte(strings.TrimPrefix(response, "OK cluster=")), &status) == nil &&
				strings.EqualFold(status.RaftState, "leader") {
				leader = strings.ReplaceAll(addr, ":", "-")
				return true
			}
		}
		return false
	}, time.Minute, 250*time.Millisecond)
	return leader
}

type processCost struct {
	cpu, rss, heap, records, payload, removed float64
}

func processSteadyCost(client *http.Client) (processCost, error) {
	var result processCost
	for i := 1; i <= 3; i++ {
		response, err := client.Get(fmt.Sprintf("http://broker-%d:9100/metrics", i))
		if err != nil {
			return result, err
		}
		metrics, err := io.ReadAll(io.LimitReader(response.Body, 8<<20))
		_ = response.Body.Close()
		if err != nil {
			return result, err
		}
		if response.StatusCode != http.StatusOK {
			return result, fmt.Errorf("broker %d exporter status %d", i, response.StatusCode)
		}
		fields := map[string]*float64{
			"process_cpu_seconds_total":                          &result.cpu,
			"process_resident_memory_bytes":                      &result.rss,
			"go_memstats_heap_alloc_bytes":                       &result.heap,
			"cursus_consumer_history_source_records_total":       &result.records,
			"cursus_consumer_history_source_payload_bytes_total": &result.payload,
			"cursus_consumer_history_removed_records_total":      &result.removed,
		}
		for _, line := range strings.Split(string(metrics), "\n") {
			key, value, found := strings.Cut(line, " ")
			if field, ok := fields[key]; found && ok {
				number, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
				if err != nil {
					return result, err
				}
				*field += number
				delete(fields, key)
			}
		}
		if len(fields) != 0 {
			return result, fmt.Errorf("broker %d missing resource metrics", i)
		}
	}
	return result, nil
}

func processSteadyHeartbeat(address string, source *BrokerInfo) error {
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
		"node_id": source.ID, "incarnation_id": source.IncarnationID, "auth_token": "cursus-test-internal-token",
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
		return fmt.Errorf("unexpected heartbeat response: %v", response.Status)
	}
	return nil
}

func processHandoffGroup(t *testing.T) string {
	t.Helper()
	for i := 0; ; i++ {
		group := fmt.Sprintf("process-coordinator-handoff-%s%d", os.Getenv("CURSUS_PROCESS_HANDOFF_LABEL"), i)
		p, err := consumerRoutePartition(group, 4)
		require.NoError(t, err)
		if p == 2 {
			return group
		}
	}
}

// The handoff uses ordinary, topology-fenced leader elections to ISR members.
// No process is promoted with incomplete data and no membership is replaced.
func TestConsumerEmptyISRProcessCoordinatorHandoff(t *testing.T) {
	if os.Getenv("CURSUS_PROCESS_LEADER_HANDOFF") != "1" {
		t.Skip("requires an isolated process cluster")
	}
	addrs := processFixtureAddresses()
	client := e2e.NewBrokerClient(addrs)
	defer client.Close()
	control := e2e.NewBrokerClient(addrs)
	defer control.Close()
	const eventTopic = "orders"
	group := processHandoffGroup(t)
	type owner struct {
		Key    string   `json:"key"`
		Leader string   `json:"leader"`
		Epoch  int      `json:"leader_epoch"`
		ISR    []string `json:"isr"`
		HWM    uint64   `json:"committed_hwm"`
	}
	readOwner := func() (owner, error) {
		response, err := control.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
		if err != nil {
			return owner{}, err
		}
		var status struct {
			Partitions []owner `json:"partitions"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(response, "OK cluster=")), &status); err != nil {
			return owner{}, err
		}
		for _, p := range status.Partitions {
			if p.Key == "__consumer_offsets-2" {
				return p, nil
			}
		}
		return owner{}, fmt.Errorf("consumer offsets partition missing")
	}
	var before owner
	require.Eventually(t, func() bool {
		p, err := readOwner()
		before = p
		return err == nil && len(p.ISR) == 3
	}, time.Minute, 250*time.Millisecond)
	const rounds = 3
	commitsPerRound := 8
	if os.Getenv("CURSUS_PROCESS_HANDOFF_EXISTING") == "1" {
		// Isolate the consumer handoff from ordinary producer pressure.
		// Every commit still advances through already committed records.
		response, err := control.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
		require.NoError(t, err)
		var status struct {
			Partitions []owner `json:"partitions"`
		}
		require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(response, "OK cluster=")), &status))
		var committed uint64
		for _, partition := range status.Partitions {
			if partition.Key == eventTopic+"-0" {
				require.Len(t, partition.ISR, 3)
				committed = partition.HWM
			}
		}
		require.GreaterOrEqual(t, committed, uint64(rounds))
		commitsPerRound = int(min(uint64(commitsPerRound), committed/rounds))
	} else {
		for i := 1; i <= rounds*commitsPerRound; i++ {
			require.NoError(t, client.PublishIdempotentToPartition(eventTopic, "process-handoff-producer", 0, uint64(i), 1, "synthetic", "all", true))
		}
	}
	generation, member, err := client.JoinGroup(eventTopic, group)
	require.NoError(t, err)
	_, err = client.SyncGroup(eventTopic, group, generation, member)
	require.NoError(t, err)
	offset := uint64(0)
	for round := 0; round < rounds; round++ {
		require.NoError(t, client.SendHeartbeat())
		current, err := readOwner()
		require.NoError(t, err)
		require.Len(t, current.ISR, 3)
		target := ""
		for _, replica := range current.ISR {
			if replica != current.Leader {
				target = replica
				break
			}
		}
		require.NotEmpty(t, target)
		started := time.Now()
		election := make(chan error, 1)
		go func() {
			command := fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=2 broker=%s", target)
			response, err := control.SendCommand("admin", command, 5*time.Second)
			if err == nil && !strings.HasPrefix(response, "OK") {
				err = fmt.Errorf("clean election rejected: %s", response)
			}
			election <- err
		}()
		// A read issued during a clean handoff may be explicitly rejected
		// while the new coordinator reconstructs its committed state.
		observed, err := client.FetchCommittedOffset(eventTopic, 0, group)
		require.NoError(t, err)
		require.Equal(t, offset, observed)
		for i := 0; i < commitsPerRound; i++ {
			offset++
			err := client.CommitOffset(eventTopic, 0, group, offset)
			if err != nil {
				t.Errorf("offset %d during round %d: %+v", offset, round, err)
				break
			}
		}
		require.NoError(t, <-election)
		if t.Failed() {
			t.FailNow()
		}
		require.Eventually(t, func() bool {
			p, err := readOwner()
			return err == nil && p.Leader == target && p.Epoch > current.Epoch && p.HWM >= current.HWM && len(p.ISR) == 3
		}, 30*time.Second, 100*time.Millisecond)
		_, err = client.SyncGroup(eventTopic, group, generation, member)
		require.NoError(t, err)
		got, err := client.FetchCommittedOffset(eventTopic, 0, group)
		require.NoError(t, err)
		require.Equal(t, offset, got)
		t.Logf("PROCESS_HANDOFF round=%d from=%s to=%s acknowledged_offset=%d elapsed=%s", round+1, current.Leader, target, got, time.Since(started))
	}
	after, err := readOwner()
	require.NoError(t, err)
	require.Greater(t, after.HWM, before.HWM)
	require.Len(t, after.ISR, 3)
	for _, partition := range []int{2, 3} {
		for group, expected := range map[string]uint64{
			fmt.Sprintf("group-%d", partition):         processFixtureEnds()[partition] - 1,
			fmt.Sprintf("transactional-%d", partition): 42,
		} {
			got, err := client.FetchCommittedOffset(eventTopic, 0, group)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		}
	}
	_, err = client.SendCommand("admin", fmt.Sprintf("LEAVE_GROUP topic=%s group=%s member=%s generation=%d", eventTopic, group, member, generation), 5*time.Second)
	require.NoError(t, err)
	response, err := control.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
	require.NoError(t, err)
	var status struct {
		Partitions []owner `json:"partitions"`
	}
	require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(response, "OK cluster=")), &status))
	cut := make(map[string]uint64, len(status.Partitions))
	for _, partition := range status.Partitions {
		require.Len(t, partition.ISR, 3)
		cut[partition.Key] = partition.HWM
	}
	encoded, err := json.Marshal(cut)
	require.NoError(t, err)
	t.Logf("PROCESS_HANDOFF_CUT=%s", encoded)
	t.Logf("PROCESS_HANDOFF_OFFSET=%d", offset)
}
