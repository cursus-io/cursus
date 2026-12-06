package e2e_cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/cursus-io/cursus/sdk"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/require"
)

func TestCooperativeBrokerGoOnlinePartitionGrowth(t *testing.T) {
	if os.Getenv("RUN_E2E_COOPERATIVE") != "1" {
		t.Skip("set RUN_E2E_COOPERATIVE=1 for isolated broker/Go fault validation")
	}
	t.Setenv("CURSUS_CLEANUP_PORT_OFFSET", cooperativeGrowthPortOffset)
	// Only the first broker bootstraps the static voter configuration.
	t.Setenv("CURSUS_COOPERATIVE_FOLLOWER_BOOTSTRAP", "false")
	fixture := givenCleanupCluster(t, composeFile, "docker-compose.consumer-cleanup.yml", "docker-compose.cooperative.yml")
	defer fixture.Cleanup()
	cfg := cooperativeE2EConfig(fixture.GetBrokerAddrs())
	cfg.Topic = "cooperative-grow"
	cfg.GroupID = "cooperative-grow-workers"
	cfg.Mode = sdk.ModeStreaming
	cfg.AutoOffsetReset = sdk.AutoOffsetResetEarliest
	cfg.EnableAutoCommit = true
	addrs := cfg.BrokerAddrs
	sendClusterTopicCommand(t, addrs, "CREATE topic="+cfg.Topic+" partitions=1 replication_factor=3 idempotent=true")
	// CREATE may return before the group coordinator applies the topic locally.
	for node := 1; node <= len(addrs); node++ {
		require.NoError(t, fixture.WhenCluster().WaitForLocalTopicDefinition(node, LocalTopicDefinition{Topic: cfg.Topic, Partitions: 1, CleanupPolicy: "delete"}, true))
	}
	require.Eventually(t, func() bool {
		for _, addr := range addrs {
			admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: []string{addr}, RequestTimeoutMS: 1000})
			if err != nil {
				return false
			}
			capabilities, err := admin.Capabilities(context.Background())
			if err != nil || !slices.Contains(capabilities.Enabled, "consumer_cooperative_partition_growth") {
				return false
			}
		}
		return true
	}, 30*time.Second, 200*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	admins := make([]*sdk.AdminClient, 0, len(addrs))
	for _, addr := range addrs {
		admin, err := sdk.NewAdminClient(&sdk.AdminConfig{BrokerAddrs: []string{addr}, RequestTimeoutMS: 1500})
		require.NoError(t, err)
		admins = append(admins, admin)
	}
	producer := e2e.NewBrokerClient(addrs)
	defer producer.Close()
	publish := func(partition int, sequence uint64) {
		t.Helper()
		require.NoError(t, eventually(t, fmt.Sprintf("publish partition %d sequence %d", partition, sequence), 30*time.Second, func() (bool, string, error) {
			err := producer.PublishIdempotentToPartition(cfg.Topic, fmt.Sprintf("growth-p%d", partition), partition, sequence, 0, fmt.Sprint(sequence), "all", true)
			return err == nil, "", err
		}))
	}
	done := make(chan error, 2)
	waitOffsets := func(expected ...uint64) {
		t.Helper()
		require.NoError(t, eventually(t, "consumer offsets", 40*time.Second, func() (bool, string, error) {
			select {
			case runErr := <-done:
				t.Fatalf("consumer exited while waiting for offsets %v: %v", expected, runErr)
			default:
			}
			var offsets []sdk.GroupOffset
			var err error
			for _, admin := range admins {
				offsets, err = admin.GroupOffsets(ctx, cfg.GroupID, cfg.Topic)
				if err == nil {
					break
				}
			}
			if err != nil || len(offsets) != len(expected) {
				return false, fmt.Sprintf("want=%v offsets=%+v", expected, offsets), err
			}
			for _, offset := range offsets {
				if offset.Partition < 0 || offset.Partition >= len(expected) || offset.Offset != expected[offset.Partition] {
					return false, fmt.Sprintf("want=%v offsets=%+v", expected, offsets), nil
				}
			}
			return true, "", nil
		}))
	}

	a, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	b, err := sdk.NewCooperativeConsumer(cfg)
	require.NoError(t, err)
	handler := func(context.Context, sdk.CooperativeMessage) error { return nil }
	go func() { done <- a.Run(ctx, handler) }()
	publish(0, 1)
	waitOffsets(1)
	go func() { done <- b.Run(ctx, handler) }()
	require.Eventually(t, func() bool {
		for node := 1; node <= 3; node++ {
			value, err := sendDirectBrokerCommand(node, "GROUP_STATUS group="+cfg.GroupID)
			if err != nil {
				continue
			}
			var status struct {
				Members    int `json:"member_count"`
				Partitions int `json:"partition_count"`
			}
			if json.Unmarshal([]byte(value), &status) == nil {
				return status.Members == 2 && status.Partitions == 1
			}
		}
		return false
	}, 15*time.Second, 100*time.Millisecond)

	sendClusterTopicCommand(t, addrs, "CREATE topic="+cfg.Topic+" partitions=4")
	for p := range 4 {
		sequence := uint64(1)
		if p == 0 {
			sequence++
		}
		publish(p, sequence)
	}
	waitOffsets(2, 1, 1, 1)
	require.Eventually(t, func() bool { return a.Stats().WorkerStarts+b.Stats().WorkerStarts >= 4 }, 10*time.Second, 50*time.Millisecond)
	require.Zero(t, a.Stats().WorkerStops, "the original grant must remain active through expansion")
	t.Log("both consumers stayed active and committed all four partitions")

	originalCoordinator := coordinatorNode(t, findGroupCoordinator(t, 1, cfg.GroupID))
	cleanupBrokerCommand(t, "stop", originalCoordinator)
	survivors := survivorNodes(originalCoordinator)
	waitForSingleRaftLeader(t, survivors, originalCoordinator)
	waitForAllBrokerReadiness(t, survivors)
	waitOffsets(2, 1, 1, 1)
	publish(3, 2)
	waitOffsets(2, 1, 1, 2)
	t.Log("replacement coordinator recovered all offsets and committed new work")

	cancel()
	for range 2 {
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(8 * time.Second):
			t.Fatal("consumer did not stop after cancellation")
		}
	}
}
