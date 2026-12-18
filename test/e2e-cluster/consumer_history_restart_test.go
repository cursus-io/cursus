package e2e_cluster

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryRestartKeepsCompactedFollower(t *testing.T) {
	if os.Getenv("RUN_E2E_CONSUMER_HISTORY") != "1" {
		t.Skip("set RUN_E2E_CONSUMER_HISTORY=1 with CURSUS_CLEANUP_PORT_OFFSET")
	}
	require.NotZero(t, cleanupPortOffset(), "an isolated port/project offset is mandatory")
	t.Setenv("CURSUS_RESTART_HISTORY_COMPACTION", "false")
	files := []string{composeFile, "docker-compose.consumer-history.yml", "docker-compose.consumer-history-restart.yml"}
	ctx := givenCleanupCluster(t, files...).WithClusterSize(3).WithTopic("restart-history").WithPartitions(1).WithAcks("all")
	defer ctx.Cleanup()
	actions := ctx.WhenCluster().StartCluster()
	defer historyFailureDiagnostics(t, ctx.GetBrokerAddrs())
	defer func() {
		if !t.Failed() {
			return
		}
		data, err := exec.Command("docker", "logs", "--tail", "1800", cleanupContainerName(2)).CombinedOutput()
		if err != nil {
			t.Logf("inspect follower recovery: %v", err)
		}
		logged := 0
		lines := strings.Split(string(data), "\n")
		for i := len(lines) - 1; i >= 0 && logged < 12; i-- {
			if strings.Contains(lines[i], "replica_recovery phase=") && strings.Contains(lines[i], "__consumer_offsets") {
				t.Log(lines[i])
				logged++
			}
		}
	}()
	project, isolated := isolateCleanupCompose(t, "cursus-cleanup-e2e", files)
	sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), "CREATE topic=restart-history partitions=1 replication_factor=3")

	const group = "restart-history-group"
	const commits = 180
	client, generation, member := joinRecoveryGroup(t, ctx.GetBrokerAddrs(), "restart-history", group)
	defer client.Close()
	for offset := 1; offset <= commits; offset++ {
		consumerHistoryCommand(t, client, fmt.Sprintf("COMMIT_OFFSET topic=restart-history partition=0 group=%s offset=%d generation=%d member=%s", group, offset, generation, member))
		if offset%5 == 0 {
			consumerHistoryCommand(t, client, fmt.Sprintf("HEARTBEAT topic=restart-history group=%s generation=%d member=%s", group, generation, member))
		}
	}
	consumerHistoryCommand(t, client, fmt.Sprintf("LEAVE_GROUP topic=restart-history group=%s generation=%d member=%s", group, generation, member))
	var metadata topicMetadata
	describe, err := ctx.GetClient().SendCommand("", "DESCRIBE topic=__consumer_offsets", 5*time.Second)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal([]byte(describe), &metadata))
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-1-9000", partition))
	}
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "uncompacted source")

	const follower = 2
	restartFollower := func(node int, compact bool) {
		t.Helper()
		flag := "CURSUS_RESTART_HISTORY_COMPACTION"
		if node == 3 {
			flag = "CURSUS_RESTART_HISTORY_PEER_COMPACTION"
		}
		t.Setenv(flag, strconv.FormatBool(compact))
		start := time.Now()
		data, err := e2e.RunCompose(composeCommandArgs(project, isolated, "up", "-d", "--no-build", "--no-deps", "--force-recreate", fmt.Sprintf("broker-%d", node))...).CombinedOutput()
		require.NoError(t, err, string(data))
		require.NoError(t, actions.waitForNodeHealth(node, fmt.Sprintf("http://localhost:%d/ready", healthPort(node))))
		waitForStableFullISRAndZeroUnderReplicated(t, ctx, "compacted follower restart")
		t.Logf("broker %d recreated with compaction=%t; Ready and full ISR after %s", node, compact, time.Since(start))
	}
	allocated := func(node int) int64 {
		t.Helper()
		// Count the blocks for logs, indexes, markers and their evidence. Raft
		// recovery bookkeeping and temporary publications are outside this tally.
		const usage = `find /app/cluster-logs/__consumer_offsets -type f \( -name '*_segment_*.log' -o -name '*_segment_*.index' -o -name '*_segment_*.log.compacted-*' \) ! -name '*.compacting' -exec stat -c '%b' {} + | awk '{ blocks += $1 } END { print blocks / 2 }'`
		data := historyMeasureDocker(t, "exec", cleanupContainerName(node), "sh", "-ec", usage)
		kib, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		require.NoError(t, err)
		return kib
	}
	before := allocated(follower)
	restartFollower(follower, true)
	require.NoError(t, eventually(t, "only broker 2 compacts history", 2*time.Minute, func() (bool, string, error) {
		metrics := historyMeasureMetricsFor(t, []int{follower})[follower]
		removed := metrics["cursus_consumer_history_removed_records_total"]
		completed := metrics[`cursus_consumer_history_runs_total{result="completed"}`]
		return removed >= commits/2 && completed > 0, fmt.Sprintf("removed=%.0f completed=%.0f", removed, completed), nil
	}))
	compacted := allocated(follower)
	require.Less(t, compacted, before)
	for _, peer := range []int{1, 3} {
		removed, err := consumerHistoryRemoved(peer)
		require.NoError(t, err)
		require.Zero(t, removed)
	}
	require.Equal(t, uint64(commits), fetchHistoryOffset(t, client, "restart-history", group))
	control := e2e.NewBrokerClient(ctx.GetBrokerAddrs()[:1])
	defer control.Close()
	stopOutsideISR := func(node int) {
		t.Helper()
		historyMeasureDocker(t, "stop", cleanupContainerName(node))
		require.NoError(t, eventually(t, "stopped replica removed from ISR", time.Minute, func() (bool, string, error) {
			reply, err := control.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
			if err != nil {
				return false, err.Error(), nil
			}
			var state struct {
				Partitions []struct {
					Topic string   `json:"topic"`
					ISR   []string `json:"isr"`
				} `json:"partitions"`
			}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(reply, "OK cluster=")), &state); err != nil {
				return false, "decode cluster status", err
			}
			var observed int
			for _, part := range state.Partitions {
				if part.Topic != "__consumer_offsets" {
					continue
				}
				observed++
				if slices.Contains(part.ISR, fmt.Sprintf("broker-%d-9000", node)) {
					return false, fmt.Sprintf("broker %d still in consumer metadata ISR", node), nil
				}
			}
			return observed == len(metadata.Partitions), fmt.Sprintf("observed %d consumer metadata partitions", observed), nil
		}))
	}
	stopOutsideISR(follower)
	sourceBefore := historyMeasureMetricsFor(t, []int{1, 3})
	restartFollower(follower, false)
	after := allocated(follower)
	sourceAfter := historyMeasureMetricsFor(t, []int{1, 3})
	const fullExport = `cursus_recovery_work_total{stage="full_export",unit="write_bytes"}`
	fullBytes := sourceAfter[1][fullExport] - sourceBefore[1][fullExport] + sourceAfter[3][fullExport] - sourceBefore[3][fullExport]
	t.Logf("broker 2 allocated KiB: initial=%d compacted=%d restarted=%d; peer full snapshot export bytes=%.0f", before, compacted, after, fullBytes)
	require.Equal(t, uint64(commits), fetchHistoryOffset(t, client, "restart-history", group))
	require.Zero(t, fullBytes, "restart must not bootstrap from an uncompacted peer")
	require.LessOrEqual(t, after, compacted, "restarting with maintenance disabled must preserve disk savings")
	// Make the preserved replica serve the metadata, so the offset assertion
	// exercises its recovered state as well as the uncompacted peers.
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-2-9000", partition))
	}
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "recovered follower promoted")
	require.Equal(t, uint64(commits), fetchHistoryOffset(t, client, "restart-history", group))

	// Broker 3 still holds the raw history. With broker 2 leading, it must
	// obtain the compacted snapshot, including the original gap hashes.
	const replacement = 3
	historyFiles := func(node int) int {
		t.Helper()
		data := historyMeasureDocker(t, "exec", cleanupContainerName(node), "sh", "-ec", "find /app/cluster-logs/__consumer_offsets -type f -name '*.history' | wc -l")
		count, err := strconv.Atoi(strings.TrimSpace(string(data)))
		require.NoError(t, err)
		return count
	}
	require.Zero(t, historyFiles(replacement))
	raw := allocated(replacement)
	sourceBefore = historyMeasureMetricsFor(t, []int{follower})
	stopOutsideISR(replacement)
	// ISR removal may select a different leader. Elect the intended donor
	// after removal, while the receiver is still stopped.
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-%d-9000", partition, follower))
	}
	restartFollower(replacement, false)
	sourceAfter = historyMeasureMetricsFor(t, []int{follower})
	imported := allocated(replacement)
	importBytes := sourceAfter[follower][fullExport] - sourceBefore[follower][fullExport]
	t.Logf("broker 3 snapshot import: raw=%d KiB compacted=%d KiB full export bytes=%.0f history files=%d", raw, imported, importBytes, historyFiles(replacement))
	require.Positive(t, importBytes, "force actual compacted snapshot transfer")
	require.Positive(t, historyFiles(replacement), "the snapshot must install the original hashes")
	require.Less(t, imported, raw)
	require.Equal(t, uint64(commits), fetchHistoryOffset(t, client, "restart-history", group))

	// Elect the peer that has never compacted. If the imported hash evidence
	// has been lost, this restart expands the replacement to the raw history.
	require.Zero(t, historyFiles(1))
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-1-9000", partition))
	}
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "raw donor promoted")
	sourceBefore = historyMeasureMetricsFor(t, []int{1, 2})
	stopOutsideISR(replacement)
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-1-9000", partition))
	}
	restartFollower(replacement, false)
	sourceAfter = historyMeasureMetricsFor(t, []int{1, 2})
	restarted := allocated(replacement)
	fullBytes = sourceAfter[1][fullExport] - sourceBefore[1][fullExport] + sourceAfter[2][fullExport] - sourceBefore[2][fullExport]
	t.Logf("broker 3 after imported snapshot restart: imported=%d KiB restarted=%d KiB full export bytes=%.0f history files=%d", imported, restarted, fullBytes, historyFiles(replacement))
	require.Zero(t, fullBytes)
	require.LessOrEqual(t, restarted, imported)
	require.Positive(t, historyFiles(replacement))
	for partition := range metadata.Partitions {
		sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), fmt.Sprintf("ELECT_LEADER topic=__consumer_offsets partition=%d broker=broker-3-9000", partition))
	}
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "snapshot receiver promoted")
	require.Equal(t, uint64(commits), fetchHistoryOffset(t, client, "restart-history", group))
}
