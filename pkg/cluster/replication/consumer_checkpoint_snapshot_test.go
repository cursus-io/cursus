package replication

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/stretchr/testify/require"
)

func TestStageConsumerCheckpointFromLogsRequiresPhysicalSnapshotCut(t *testing.T) {
	root := t.TempDir()
	logDir := filepath.Join(root, "logs")
	cfg := config.DefaultConfig()
	cfg.LogDir = logDir
	cfg.EnabledDistribution = true
	for i := 0; i < 4; i++ {
		handler, err := disk.NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, i)
		require.NoError(t, err)
		partition := topic.NewPartition(i, config.ConsumerOffsetsTopicName, handler, nil, cfg)
		require.NoError(t, partition.ReconcileCommittedHWM(0))
		partition.Close()
		require.NoError(t, handler.Close())
	}
	state := fsm.BrokerFSMState{
		Version: fsm.SnapshotVersionCurrent, Applied: 42,
		TopicState: map[string]*topic.Definition{config.ConsumerOffsetsTopicName: {
			Name: config.ConsumerOffsetsTopicName, Partitions: 4, LifecycleEpoch: 1,
		}},
		PartitionMetadata: make(map[string]*fsm.PartitionMetadata),
	}
	for i := 0; i < 4; i++ {
		state.PartitionMetadata[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, i)] = &fsm.PartitionMetadata{
			CommittedHWMKnown: true, CommittedHWM: 0, LifecycleEpoch: 1, PartitionCount: 4,
		}
	}
	snapshot := writeConsumerProofTestSnapshot(t, filepath.Join(root, "source"), state)
	result, err := StageConsumerCheckpointFromLogs(context.Background(), snapshot, logDir, filepath.Join(root, "staged"))
	require.NoError(t, err)
	staged, err := readConsumerProofSnapshot(result.Snapshot)
	require.NoError(t, err)
	require.Equal(t, coordinator.ConsumerRecoveryCheckpointVersion, staged.recovery.Version)
	require.True(t, staged.recovery.KnownComplete)
	require.Equal(t, []uint64{0, 0, 0, 0}, staged.recovery.ReplayStartOffsets)

	state.PartitionMetadata[config.ConsumerOffsetsTopicName+"-0"].CommittedHWM = 1
	ahead := writeConsumerProofTestSnapshot(t, filepath.Join(root, "ahead"), state)
	_, err = StageConsumerCheckpointFromLogs(context.Background(), ahead, logDir, filepath.Join(root, "rejected"))
	require.ErrorContains(t, err, "below snapshot HWM")
	require.NoDirExists(t, filepath.Join(root, "rejected"))
}
