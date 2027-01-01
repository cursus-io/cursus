package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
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

func TestStageConsumerCheckpointMaterializesCommittedLifecycle(t *testing.T) {
	root := t.TempDir()
	logDir := filepath.Join(root, "logs")
	cfg := config.DefaultConfig()
	cfg.LogDir = logDir
	cfg.EnabledDistribution = true
	cfg.DiskMinFreePercent = 0
	activity := time.Unix(2, 0).UTC()
	for i := 0; i < 4; i++ {
		handler, err := disk.NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, i)
		require.NoError(t, err)
		partition := topic.NewPartition(i, config.ConsumerOffsetsTopicName, handler, nil, cfg)
		require.NoError(t, partition.ReconcileCommittedHWM(0))
		if i == 0 {
			registration := coordinator.ConsumerMetadataRecord{
				Version: coordinator.ConsumerMetadataRecordVersion,
				Type:    coordinator.ConsumerMetadataRecordRegistration,
				Group:   "workers", Topic: "events", PartitionCount: 1, Epoch: 1,
				Timestamp: time.Unix(1, 0).UTC(),
			}
			record := coordinator.ConsumerMetadataRecord{
				Version: coordinator.ConsumerMetadataRecordVersionLifecycle,
				Type:    coordinator.ConsumerMetadataRecordLifecycleSnapshot,
				Group:   "workers", Epoch: 1, Revision: 2, Timestamp: activity,
				Lifecycle: &coordinator.GroupLifecycleSnapshot{
					TopicName: "events", Generation: 2, Partitions: []int{0},
					Members:      []coordinator.GroupLifecycleMember{{ID: "new", Assignments: []int{0}}},
					LastActivity: activity, LastRebalance: activity,
				},
			}
			registrationPayload, err := json.Marshal(registration)
			require.NoError(t, err)
			payload, err := json.Marshal(record)
			require.NoError(t, err)
			digest := sha256.Sum256([]byte(record.Group))
			suffix := hex.EncodeToString(digest[:])
			require.NoError(t, partition.EnqueueBatchLeader([]types.Message{
				{Key: "cursus.consumer.group.v1." + suffix, Payload: string(registrationPayload)},
				{Key: "cursus.consumer.lifecycle.v1." + suffix, Payload: string(payload)},
			}))
			partition.SetHWM(2)
			partition.FlushDisk()
		}
		partition.Close()
		require.NoError(t, handler.Close())
	}
	before := &coordinator.GroupStateSnapshot{
		TopicName: "events", RegistrationEpoch: 1, Generation: 1,
		Members: map[string][]int{"old": {0}}, Partitions: []int{0},
		LastActivity: time.Unix(1, 0).UTC(), LastRebalance: time.Unix(1, 0).UTC(),
		Offsets: map[string]map[int]uint64{},
	}
	state := fsm.BrokerFSMState{
		Version: fsm.SnapshotVersionCurrent, Applied: 42,
		TopicState: map[string]*topic.Definition{config.ConsumerOffsetsTopicName: {
			Name: config.ConsumerOffsetsTopicName, Partitions: 4, LifecycleEpoch: 1,
		}},
		PartitionMetadata: make(map[string]*fsm.PartitionMetadata),
		GroupState:        map[string]*coordinator.GroupStateSnapshot{"workers": before},
	}
	for i := 0; i < 4; i++ {
		end := uint64(0)
		if i == 0 {
			end = 2
		}
		state.PartitionMetadata[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, i)] = &fsm.PartitionMetadata{
			CommittedHWMKnown: true, CommittedHWM: end, LifecycleEpoch: 1, PartitionCount: 4,
		}
	}
	snapshot := writeConsumerProofTestSnapshot(t, filepath.Join(root, "source"), state)
	result, err := stageConsumerCheckpointFromLogs(context.Background(), snapshot, logDir, filepath.Join(root, "staged"), cfg)
	require.NoError(t, err)
	staged, err := readConsumerProofSnapshot(result.Snapshot)
	require.NoError(t, err)
	var groups map[string]*coordinator.GroupStateSnapshot
	require.NoError(t, json.Unmarshal(staged.fields["groupState"], &groups))
	require.Equal(t, staged.recovery.RaftCompatibilityState, groups)
	require.Equal(t, 2, groups["workers"].Generation)
	require.Contains(t, groups["workers"].Members, "new")
	require.NotContains(t, groups["workers"].Members, "old")
	original, err := readConsumerProofSnapshot(snapshot)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(original.fields["groupState"], &groups))
	require.Equal(t, 1, groups["workers"].Generation)
}
