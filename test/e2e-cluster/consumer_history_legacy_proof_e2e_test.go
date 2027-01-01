package e2e_cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc64"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryLegacyProofRecovery(t *testing.T) {
	if os.Getenv("RUN_E2E_CONSUMER_HISTORY_LEGACY_PROOF") != "1" {
		t.Skip("set RUN_E2E_CONSUMER_HISTORY_LEGACY_PROOF=1 with CURSUS_CLEANUP_PORT_OFFSET")
	}
	testConsumerHistoryLegacyProofRecovery(t, false)
}

func TestConsumerHistoryLegacyCheckpointRecovery(t *testing.T) {
	if os.Getenv("RUN_E2E_CONSUMER_HISTORY_LEGACY_CHECKPOINT") != "1" {
		t.Skip("set RUN_E2E_CONSUMER_HISTORY_LEGACY_CHECKPOINT=1 with CURSUS_CLEANUP_PORT_OFFSET")
	}
	testConsumerHistoryLegacyProofRecovery(t, true)
}

func testConsumerHistoryLegacyProofRecovery(t *testing.T, checkpoint bool) {
	require.NotZero(t, cleanupPortOffset(), "an isolated port/project offset is mandatory")
	t.Setenv("CURSUS_LEGACY_PROOF_COMPACTION", "false")
	files := []string{composeFile, "docker-compose.consumer-history.yml", "docker-compose.consumer-history-proof.yml"}
	ctx := givenCleanupCluster(t, files...).WithClusterSize(3).WithTopic("proof-events").WithPartitions(1).WithAcks("all")
	defer ctx.Cleanup()
	actions := ctx.WhenCluster().StartCluster()
	addrs := ctx.GetBrokerAddrs()
	defer historyFailureDiagnostics(t, addrs)
	const topic, group = "proof-events", "proof-workers"
	sendClusterTopicCommand(t, addrs, "CREATE topic=proof-events partitions=1 replication_factor=3")
	client, generation, member := joinRecoveryGroup(t, addrs, topic, group)
	defer client.Close()
	for revision := 1; revision <= 100; revision++ {
		consumerHistoryCommand(t, client, fmt.Sprintf("COMMIT_OFFSET topic=%s partition=0 group=%s offset=%d generation=%d member=%s", topic, group, revision, generation, member))
		if revision%5 == 0 {
			consumerHistoryCommand(t, client, fmt.Sprintf("HEARTBEAT topic=%s group=%s member=%s generation=%d", topic, group, member, generation))
		}
		if revision%20 == 0 {
			time.Sleep(1100 * time.Millisecond)
		}
	}
	consumerHistoryCommand(t, client, fmt.Sprintf("LEAVE_GROUP topic=%s group=%s member=%s generation=%d", topic, group, member, generation))
	require.Equal(t, uint64(100), fetchHistoryOffset(t, client, topic, group))
	expectedGroup, err := legacyProofGroupState(client, group)
	require.NoError(t, err)
	require.Positive(t, expectedGroup.Generation)
	require.Zero(t, expectedGroup.MemberCount)
	for node := 1; node <= 3; node++ {
		cut, err := actions.LocalClusterStatus(node)
		require.NoError(t, err)
		_, err = actions.WaitForLocalSnapshot(node, cut.RaftAppliedIndex)
		require.NoError(t, err, "snapshot after seeding broker %d", node)
	}

	cleanupBrokerCommand(t, "stop", 1, 2, 3)
	for node := 1; node <= 3; node++ {
		stageProofFixture(t, node, checkpoint)
	}
	project, isolatedFiles := isolateCleanupCompose(t, "cursus-cleanup-e2e", files)
	t.Setenv("CURSUS_LEGACY_PROOF_COMPACTION", "true")
	output, err := e2e.RunCompose(composeCommandArgs(project, isolatedFiles, "up", "-d", "--force-recreate", "--no-build")...).CombinedOutput()
	require.NoError(t, err, string(output))
	waitForAllBrokerReadiness(t, []int{1, 2, 3})
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "staged consumer proof")
	require.NoError(t, eventually(t, "compaction on all replicas after proof staging", 2*time.Minute, func() (bool, string, error) {
		for node := 1; node <= 3; node++ {
			removed, err := consumerHistoryRemoved(node)
			if err != nil || removed == 0 {
				return false, fmt.Sprintf("broker=%d removed=%v", node, removed), err
			}
		}
		return true, "all replicas compacted", nil
	}))

	compacted := e2e.NewBrokerClient(addrs)
	defer compacted.Close()
	compactedGroup, err := legacyProofGroupState(compacted, group)
	require.NoError(t, err)
	require.Equal(t, expectedGroup, compactedGroup, "consumer group after compaction")

	oldCoordinator := findGroupCoordinator(t, 1, group)
	stopped := coordinatorNode(t, oldCoordinator)
	cleanupBrokerCommand(t, "stop", stopped)
	survivors := survivorNodes(stopped)
	waitForSingleRaftLeader(t, survivors, stopped)
	waitForAllBrokerReadiness(t, survivors)
	require.NoError(t, eventually(t, "new owner and committed offset after coordinator failover", clusterReadyTimeout, func() (bool, string, error) {
		newCoordinator := ""
		for _, node := range survivors {
			id, err := findGroupCoordinatorFrom(node, group)
			if err != nil || id == "" || id == oldCoordinator || newCoordinator != "" && id != newCoordinator {
				return false, fmt.Sprintf("broker %d coordinator=%s, previous=%s, peer=%s", node, id, oldCoordinator, newCoordinator), err
			}
			newCoordinator = id
		}
		peer := e2e.NewBrokerClient(clusterBrokerAddrsForNodes(survivors))
		defer peer.Close()
		offset, err := peer.FetchCommittedOffset(topic, 0, group)
		if err != nil {
			return false, "committed offset unavailable during coordinator recovery", err
		}
		require.Equal(t, uint64(100), offset)
		failedOverGroup, err := legacyProofGroupState(peer, group)
		if err != nil {
			return false, "group state unavailable during coordinator recovery", err
		}
		require.Equal(t, expectedGroup, failedOverGroup, "consumer group after coordinator failover")
		return true, fmt.Sprintf("coordinator=%s offset=%d", newCoordinator, offset), nil
	}))

	cleanupBrokerCommand(t, "start", stopped)
	waitForAllBrokerReadiness(t, []int{1, 2, 3})
	waitForStableFullISRAndZeroUnderReplicated(t, ctx, "staged consumer proof after failover")
	restarted := e2e.NewBrokerClient(addrs)
	defer restarted.Close()
	require.Equal(t, uint64(100), fetchHistoryOffset(t, restarted, topic, group))
	restartedGroup, err := legacyProofGroupState(restarted, group)
	require.NoError(t, err)
	require.Equal(t, expectedGroup, restartedGroup, "consumer group after restart")
}

func legacyProofGroupState(client *e2e.BrokerClient, group string) (*e2e.ConsumerGroupStatus, error) {
	status, err := client.GetConsumerGroupStatus(group)
	if err != nil {
		return nil, err
	}
	// The group is deliberately empty. Compare generation, state, membership
	// and topic partitions, leaving the coordinator's rebalance clock out.
	status.LastRebalance = time.Time{}
	return status, nil
}

func stageProofFixture(t *testing.T, node int, checkpoint bool) {
	t.Helper()
	const snapshots = "/app/cluster-logs/raft/snapshots/"
	name := cleanupContainerName(node)
	root := t.TempDir()
	source := filepath.Join(root, "source")
	require.NoError(t, os.Mkdir(source, 0o700))
	// The containers are stopped and their volumes belong to this explicitly
	// isolated compose project. Convert a disposable snapshot copy to legacy
	// state; retain the exact original independently verified donor.
	out, err := exec.CommandContext(t.Context(), "docker", "cp", name+":"+strings.TrimSuffix(snapshots, "/"), source).CombinedOutput()
	require.NoError(t, err, string(out))
	store, err := raft.NewFileSnapshotStore(source, 3, io.Discard)
	require.NoError(t, err)
	list, err := store.List()
	require.NoError(t, err)
	require.NotEmpty(t, list)
	id := list[0].ID
	donor := filepath.Join(source, "snapshots", id)
	legacy := filepath.Join(root, "legacy", "snapshots", id)
	require.NoError(t, os.MkdirAll(legacy, 0o700))
	raw, err := os.ReadFile(filepath.Join(donor, "state.bin"))
	require.NoError(t, err)
	var state map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &state))
	require.Contains(t, state, "consumerRecovery")
	delete(state, "consumerRecovery")
	if checkpoint {
		// Production legacy snapshots carry a v1 envelope with both authority
		// flags unknown. Keep that shape while deriving proof from real logs.
		state["consumerRecovery"] = json.RawMessage(`{"version":1,"known_complete":false,"raft_compatibility_known":false,"source_partitions_known":false}`)
	}
	raw, err = json.Marshal(state)
	require.NoError(t, err)
	metaBytes, err := os.ReadFile(filepath.Join(donor, "meta.json"))
	require.NoError(t, err)
	var meta struct {
		raft.SnapshotMeta
		CRC []byte
	}
	require.NoError(t, json.Unmarshal(metaBytes, &meta))
	digest := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = digest.Write(raw)
	meta.CRC, meta.Size = digest.Sum(nil), int64(len(raw))
	metaBytes, err = json.Marshal(meta)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "state.bin"), raw, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "meta.json"), metaBytes, 0o600))

	output := filepath.Join(root, "staged")
	var staged replication.StagedConsumerProofSnapshot
	if checkpoint {
		copyDir := filepath.Join(root, "log-copy")
		require.NoError(t, os.Mkdir(copyDir, 0o700))
		out, err = exec.CommandContext(t.Context(), "docker", "cp", name+":/app/cluster-logs", copyDir).CombinedOutput()
		require.NoError(t, err, string(out))
		staged, err = replication.StageConsumerCheckpointFromLogs(t.Context(), legacy, filepath.Join(copyDir, "cluster-logs"), output)
	} else {
		_, err = replication.StageConsumerProofSnapshot(legacy, legacy, output)
		require.ErrorContains(t, err, "lacks complete consumer recovery evidence")
		require.NoDirExists(t, output)
		staged, err = replication.StageConsumerProofSnapshot(legacy, donor, output)
	}
	require.NoError(t, err)
	image, err := exec.CommandContext(t.Context(), "docker", "inspect", "--format", "{{.Image}}", name).CombinedOutput()
	require.NoError(t, err, string(image))
	// Write as the image's cursus user so the stopped broker can read the
	// staged files on restart. docker cp would make these 0600 files root-owned.
	for _, file := range []string{"state.bin", "meta.json"} {
		data, err := os.ReadFile(filepath.Join(staged.Snapshot, file))
		require.NoError(t, err)
		destination := snapshots + id + "/" + file
		cmd := exec.CommandContext(t.Context(), "docker", "run", "--rm", "-i", "--network", "none",
			"--pull", "never", "--volumes-from", name, "--entrypoint", "/bin/sh", strings.TrimSpace(string(image)),
			"-c", `set -eu; cat > "$1.staged"; mv "$1.staged" "$1"`, "sh", destination)
		cmd.Stdin = bytes.NewReader(data)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
}
