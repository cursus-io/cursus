package e2e_cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/sdk"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const cooperativePartitionCount = 6

func cooperativeE2EConfig(addrs []string) *sdk.ConsumerConfig {
	cfg := sdk.NewDefaultConsumerConfig()
	cfg.BrokerAddrs = append([]string(nil), addrs...)
	for i, addr := range cfg.BrokerAddrs {
		cfg.BrokerAddrs[i] = strings.Replace(addr, "localhost:", "127.0.0.1:", 1)
	}
	cfg.Topic = "cooperative-live"
	cfg.GroupID = "cooperative-live-workers"
	cfg.HeartbeatIntervalMS = 200
	cfg.PollInterval = 10 * time.Millisecond
	cfg.RequestTimeoutMS = 5000
	cfg.PollTimeoutMS = 2000
	cfg.BatchSize = 8
	cfg.MaxPollRecords = 8
	return cfg
}

// This subprocess intentionally has no graceful shutdown in the crash test.
// Killing it exercises actual Go SDK connection loss and session expiration.
func TestCooperativeCrashClientProcess(t *testing.T) {
	if os.Getenv("CURSUS_COOPERATIVE_CHILD") != "1" {
		t.Skip("crash fixture child")
	}
	consumer, err := sdk.NewCooperativeConsumer(cooperativeE2EConfig(strings.Split(os.Getenv("CURSUS_COOPERATIVE_ADDRS"), ",")))
	require.NoError(t, err)
	go func() {
		for {
			if consumer.Stats().WorkerStarts >= 3 {
				_ = os.WriteFile(os.Getenv("CURSUS_COOPERATIVE_READY"), []byte("ready"), 0o600)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	require.NoError(t, consumer.Run(context.Background(), func(context.Context, sdk.CooperativeMessage) error { return nil }))
}

// Separate the published ports of the two Compose fixtures and keep them below
// the default Linux ephemeral range to avoid races with outgoing connections.
const (
	cooperativeFaultPortOffset  = "12000"
	cooperativeGrowthPortOffset = "12500"
)

func TestCooperativeBrokerGoFaultRecovery(t *testing.T) {
	if os.Getenv("RUN_E2E_COOPERATIVE") != "1" {
		t.Skip("set RUN_E2E_COOPERATIVE=1 for isolated broker/Go fault validation")
	}
	// Reuse the tested isolated compose generator; never touch a developer cluster.
	t.Setenv("CURSUS_CLEANUP_PORT_OFFSET", cooperativeFaultPortOffset)
	fixture := givenCleanupCluster(t, composeFile, "docker-compose.consumer-cleanup.yml", "docker-compose.cooperative.yml")
	defer fixture.Cleanup()
	addrs := fixture.GetBrokerAddrs()
	// Docker Desktop's IPv6 loopback proxy can stall parallel Wire clients.
	// Pin this isolated host-published fixture to the advertised IPv4 addresses.
	for i, addr := range addrs {
		addrs[i] = strings.Replace(addr, "localhost:", "127.0.0.1:", 1)
	}
	cfg := cooperativeE2EConfig(addrs)
	sendClusterTopicCommand(t, addrs, "CREATE topic="+cfg.Topic+" partitions=6 replication_factor=3 idempotent=true")
	// METADATA is local; DESCRIBE forwards to the leader and cannot prove
	// that the selected group coordinator has applied topic creation yet.
	for node := 1; node <= 3; node++ {
		require.NoError(t, fixture.WhenCluster().WaitForLocalTopicDefinition(node, LocalTopicDefinition{Topic: cfg.Topic, Partitions: 6, CleanupPolicy: "delete"}, true))
	}
	require.Eventually(t, func() bool {
		for _, addr := range addrs {
			admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: []string{addr}, RequestTimeoutMS: 1000})
			if err != nil {
				return false
			}
			capabilities, err := admin.Capabilities(context.Background())
			if err != nil {
				return false
			}
			found := false
			for _, feature := range capabilities.Enabled {
				found = found || feature == "consumer_cooperative_v1"
			}
			if !found {
				return false
			}
		}
		return true
	}, 30*time.Second, 200*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	publishCtx, stopPublishing := context.WithCancel(ctx)
	defer stopPublishing()
	var published [cooperativePartitionCount]atomic.Uint64
	publishDone := make(chan struct{})
	go func() {
		defer close(publishDone)
		client := e2e.NewBrokerClient(addrs)
		defer client.Close()
		sequence := [6]uint64{1, 1, 1, 1, 1, 1}
		failures := 0
		for publishCtx.Err() == nil {
			for p := 0; p < 6 && publishCtx.Err() == nil; p++ {
				payload := fmt.Sprintf("p%d-%d-%s", p, sequence[p], strings.Repeat("x", 128))
				if err := client.PublishIdempotentToPartition(cfg.Topic, fmt.Sprintf("cooperative-p%d", p), p, sequence[p], 0, payload, "all", true); err == nil {
					published[p].Store(sequence[p])
					sequence[p]++
				} else {
					failures++
					if failures <= 3 {
						t.Logf("publisher partition=%d seq=%d error=%v", p, sequence[p], err)
					}
				}
				select {
				case <-publishCtx.Done():
					return
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-publishDone })
	var mu sync.Mutex
	phase := "initial"
	setPhase := func(next string) {
		mu.Lock()
		phase = next
		mu.Unlock()
		t.Logf("fault_phase_start=%s", next)
	}
	type delivery struct {
		phase  string
		member string
		epoch  uint64
	}
	previousDelivery := make(map[string]delivery)
	duplicatesByPhase := make(map[string]int)
	duplicatesByGrant := make(map[string]int)
	sameGrantDuplicates := 0
	counts := make(map[int]int)
	seen := make(map[string]int)
	last := make(map[int]time.Time)
	gaps := make(map[int]time.Duration)
	var replayBytes uint64
	handler := func(ctx context.Context, m sdk.CooperativeMessage) error {
		p := m.Ownership.Grant.Partition.Partition
		now := time.Now()
		mu.Lock()
		counts[p]++
		key := fmt.Sprintf("%d/%d", p, m.Offset)
		if seen[key] > 0 {
			replayBytes += uint64(len(m.Payload))
			previous := previousDelivery[key]
			duplicatesByPhase[phase]++
			duplicatesByGrant[fmt.Sprintf("%s/%d/%d", m.Ownership.Grant.Member, m.Ownership.Grant.Epoch, p)]++
			sameGrant := previous.member == m.Ownership.Grant.Member && previous.epoch == m.Ownership.Grant.Epoch
			if sameGrant {
				sameGrantDuplicates++
			}
			t.Logf("duplicate phase=%s partition=%d offset=%d bytes=%d previous_phase=%s previous_member=%s previous_grant=%d member=%s grant=%d same_grant=%t", phase, p, m.Offset, len(m.Payload), previous.phase, previous.member, previous.epoch, m.Ownership.Grant.Member, m.Ownership.Grant.Epoch, sameGrant)
		}
		previousDelivery[key] = delivery{phase, m.Ownership.Grant.Member, m.Ownership.Grant.Epoch}
		seen[key]++
		if previous := last[p]; !previous.IsZero() && now.Sub(previous) > gaps[p] {
			gaps[p] = now.Sub(previous)
		}
		last[p] = now
		mu.Unlock()
		return nil
	}
	a, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	doneA := make(chan error, 1)
	go func() {
		err := a.Run(ctx, handler)
		t.Logf("consumer A exit: %v stats=%+v", err, a.Stats())
		doneA <- err
	}()
	require.Eventually(t, func() bool { return a.Stats().WorkerStarts == 6 }, 20*time.Second, 50*time.Millisecond)
	waitProgress := func(phase string) {
		t.Helper()
		mu.Lock()
		before := counts[0]
		mu.Unlock()
		timer := time.NewTimer(60 * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case err := <-doneA:
				t.Fatalf("%s consumer stopped: %v", phase, err)
			case <-timer.C:
				t.Fatalf("%s made no progress; stats=%+v", phase, a.Stats())
			case <-ticker.C:
				mu.Lock()
				progressed := counts[0] >= before+3
				mu.Unlock()
				if progressed {
					return
				}
			}
		}
	}
	waitProgress("initial")
	b, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	ctxB, cancelB := context.WithCancel(ctx)
	defer cancelB()
	doneB := make(chan error, 1)
	joinStart := time.Now()
	setPhase("member_join")
	go func() {
		err := b.Run(ctxB, handler)
		t.Logf("consumer B exit: %v stats=%+v", err, b.Stats())
		doneB <- err
	}()
	joined := assert.Eventually(t, func() bool { return b.Stats().WorkerStarts == 3 && a.Stats().WorkerStops == 3 }, 20*time.Second, 50*time.Millisecond)
	require.True(t, joined, "join stats A=%+v B=%+v", a.Stats(), b.Stats())
	waitProgress("member join")
	require.Equal(t, uint64(6), a.Stats().WorkerStarts)
	t.Logf("phase=join convergence_ms=%d moved_partitions=3 retained_worker_restarts=0", time.Since(joinStart).Milliseconds())
	setPhase("member_leave")
	cancelB()
	require.ErrorIs(t, <-doneB, context.Canceled)
	require.Eventually(t, func() bool { return a.Stats().WorkerStarts == 9 }, 20*time.Second, 50*time.Millisecond)
	waitProgress("member leave")
	ready := filepath.Join(t.TempDir(), "ready")
	childLog, err := os.Create(filepath.Join(t.TempDir(), "child.log"))
	require.NoError(t, err)
	defer func() { _ = childLog.Close() }()
	child := exec.Command(os.Args[0], "-test.run=^TestCooperativeCrashClientProcess$", "-test.timeout=5m")
	child.Env = append(os.Environ(), "CURSUS_COOPERATIVE_CHILD=1", "CURSUS_COOPERATIVE_ADDRS="+strings.Join(addrs, ","), "CURSUS_COOPERATIVE_READY="+ready)
	child.Stdout = childLog
	child.Stderr = childLog
	setPhase("crash_client_join")
	require.NoError(t, child.Start())
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	require.Eventually(t, func() bool { _, err := os.Stat(ready); return err == nil }, 25*time.Second, 100*time.Millisecond)
	crashStart := time.Now()
	setPhase("client_crash")
	require.NoError(t, child.Process.Kill())
	require.Error(t, child.Wait())
	waitProgress("client crash, retained partitions")
	require.Eventually(t, func() bool { return a.Stats().WorkerStarts == 12 }, 40*time.Second, 100*time.Millisecond)
	t.Logf("phase=client_crash recovery_ms=%d rebuilt_workers=3", time.Since(crashStart).Milliseconds())
	oldCoordinator := coordinatorNode(t, findGroupCoordinator(t, 1, cfg.GroupID))
	failoverStart := time.Now()
	setPhase("coordinator_failover")
	cleanupBrokerCommand(t, "stop", oldCoordinator)
	survivors := survivorNodes(oldCoordinator)
	waitForSingleRaftLeader(t, survivors, oldCoordinator)
	waitForAllBrokerReadiness(t, survivors)
	waitProgress("coordinator failover")
	t.Logf("phase=coordinator_failover progress_recovery_ms=%d", time.Since(failoverStart).Milliseconds())
	restartStart := time.Now()
	setPhase("coordinator_restart")
	cleanupBrokerCommand(t, "start", oldCoordinator)
	waitForAllBrokerReadiness(t, []int{1, 2, 3})
	waitProgress("coordinator restart")
	t.Logf("phase=coordinator_restart progress_recovery_ms=%d", time.Since(restartStart).Milliseconds())
	for node := 1; node <= 3; node++ {
		setPhase(fmt.Sprintf("rolling_restart_%d", node))
		restartStart := time.Now()
		cleanupBrokerCommand(t, "restart", node)
		waitForAllBrokerReadiness(t, []int{1, 2, 3})
		waitProgress(fmt.Sprintf("rolling restart %d", node))
		t.Logf("phase=rolling_restart node=%d progress_recovery_ms=%d", node, time.Since(restartStart).Milliseconds())
	}
	require.Equal(t, uint64(12), a.Stats().WorkerStarts, "broker restarts should retain valid SDK workers")
	stopPublishing()
	<-publishDone
	// Raft recovery may leave the first address serving partition metadata
	// while another broker owns the group. Retry the read across the brokers.
	adminConfig := sdk.NewDefaultAdminConfig()
	adminConfig.BrokerAddrs = addrs
	adminConfig.RequestTimeoutMS = 2000
	admin, err := sdk.NewAdminClient(adminConfig)
	require.NoError(t, err)
	var acknowledged [cooperativePartitionCount]uint64
	for partition := range acknowledged {
		acknowledged[partition] = published[partition].Load()
	}
	// HWM must come from the applied Raft leader, not the arbitrary broker
	// serving the SDK's LIST_OFFSETS request. The group commits still come
	// from the group's authoritative coordinator.
	require.NoError(t, eventually(t, "all acknowledged records to reach committed consumer offsets", 60*time.Second, func() (bool, string, error) {
		hwm, err := cooperativeCommittedWatermarks(cfg.Topic)
		if err != nil {
			return false, "read Raft committed watermarks", err
		}
		offsets, err := admin.GroupOffsets(ctx, cfg.GroupID, cfg.Topic)
		if err != nil {
			return false, fmt.Sprintf("acknowledged=%v committed_hwm=%v SDK=%+v", acknowledged, hwm, a.Stats()), err
		}
		err = validateCooperativeDrain(acknowledged, hwm, offsets)
		return err == nil, fmt.Sprintf("SDK=%+v", a.Stats()), err
	}))
	t.Log("all_partitions_drained=true committed_consumer_offsets_equal_log_end=true")
	cancel()
	err = <-doneA
	require.True(t, errors.Is(err, context.Canceled), "%v", err)
	stats := a.Stats()
	peerStats := b.Stats()
	mu.Lock()
	duplicates := 0
	for _, n := range seen {
		if n > 1 {
			duplicates += n - 1
		}
	}
	t.Logf("scope=parent_and_graceful_peer delivered_records=%d fetched_records=%d fetched_payload_bytes=%d duplicate_deliveries=%d replay_payload_bytes=%d retained_partition_0_max_gap_ms=%d worker_starts=%d duplicates_by_phase=%v same_grant_duplicates=%d", stats.DeliveredRecords+peerStats.DeliveredRecords, stats.FetchedRecords+peerStats.FetchedRecords, stats.FetchedPayloadBytes+peerStats.FetchedPayloadBytes, duplicates, replayBytes, gaps[0].Milliseconds(), stats.WorkerStarts, duplicatesByPhase, sameGrantDuplicates)
	assert.Zero(t, sameGrantDuplicates, "connection recovery must not redeliver within an unchanged grant")
	for grant, n := range duplicatesByGrant {
		assert.LessOrEqual(t, n, cfg.BatchSize, "a transferred partition must retain the one-batch replay bound: %s", grant)
	}
	mu.Unlock()
}

func cooperativeCommittedWatermarks(topic string) (map[int]uint64, error) {
	var lastErr error
	for node := 1; node <= 3; node++ {
		response, err := sendDirectBrokerCommand(node, "CLUSTER_STATUS")
		if err != nil {
			lastErr = err
			continue
		}
		payload, found := strings.CutPrefix(response, "OK cluster=")
		if !found {
			return nil, fmt.Errorf("unexpected cluster status from broker %d: %q", node, response)
		}
		var status struct {
			RaftState        string              `json:"raft_state"`
			RaftAppliedIndex uint64              `json:"raft_applied_index"`
			RaftCommitIndex  uint64              `json:"raft_commit_index"`
			Partitions       []ackFaultPartition `json:"partitions"`
		}
		if err := json.Unmarshal([]byte(payload), &status); err != nil {
			return nil, fmt.Errorf("decode cluster status from broker %d: %w", node, err)
		}
		if status.RaftState != "Leader" || status.RaftAppliedIndex < status.RaftCommitIndex {
			continue
		}
		hwm := make(map[int]uint64)
		for _, partition := range status.Partitions {
			if partition.Topic == topic {
				hwm[partition.Partition] = partition.CommittedHWM
			}
		}
		return hwm, nil
	}
	if lastErr != nil {
		return nil, fmt.Errorf("no caught-up Raft leader: %w", lastErr)
	}
	return nil, fmt.Errorf("no caught-up Raft leader")
}

func validateCooperativeDrain(acknowledged [cooperativePartitionCount]uint64, hwm map[int]uint64, offsets []sdk.GroupOffset) error {
	if len(hwm) != len(acknowledged) || len(offsets) != len(acknowledged) {
		return fmt.Errorf("need all partition offsets: acknowledged=%v committed_hwm=%v group_offsets=%+v", acknowledged, hwm, offsets)
	}
	var seen [cooperativePartitionCount]bool
	var differences []string
	for _, offset := range offsets {
		id := offset.Partition
		if id < 0 || id >= len(seen) || seen[id] {
			return fmt.Errorf("unexpected or duplicate group offset partition %d", id)
		}
		seen[id] = true
		end, found := hwm[id]
		if !found || offset.Offset != end || end < acknowledged[id] {
			differences = append(differences, fmt.Sprintf("P%d acknowledged=%d committed=%d raft_hwm=%d known=%t local_hwm=%d",
				id, acknowledged[id], offset.Offset, end, found, offset.Latest))
		}
	}
	if len(differences) != 0 {
		return errors.New(strings.Join(differences, "; "))
	}
	return nil
}

func TestCooperativeDrainUsesRaftWatermarks(t *testing.T) {
	acknowledged := [cooperativePartitionCount]uint64{11, 12, 13, 14, 15, 16}
	hwm := make(map[int]uint64)
	var offsets []sdk.GroupOffset
	for partition, count := range acknowledged {
		hwm[partition] = count
		offsets = append(offsets, sdk.GroupOffset{Partition: partition, Offset: count, Latest: count})
	}
	offsets[1].Latest--
	require.NoError(t, validateCooperativeDrain(acknowledged, hwm, offsets), "a stale local watermark must not fail a fully committed group")

	hwm[2]++ // A write can commit without the publisher observing its ACK.
	require.ErrorContains(t, validateCooperativeDrain(acknowledged, hwm, offsets), "P2 acknowledged=13 committed=13 raft_hwm=14")
	offsets[2].Offset++
	require.NoError(t, validateCooperativeDrain(acknowledged, hwm, offsets))

	offsets[3].Offset--
	hwm[3]--
	require.ErrorContains(t, validateCooperativeDrain(acknowledged, hwm, offsets), "P3 acknowledged=14 committed=13 raft_hwm=13")
	offsets[4] = offsets[3]
	require.ErrorContains(t, validateCooperativeDrain(acknowledged, hwm, offsets), "duplicate group offset partition 3")
}
