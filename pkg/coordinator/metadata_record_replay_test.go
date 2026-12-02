package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

type metadataReplayHandler struct {
	messages map[int][]types.Message
	starts   map[int]uint64
}

// Deferred startup fixtures perform the same exclusive prepare/install/complete
// sequence as the controller, with a fixed in-memory physical generation.
func recoverDeferredMetadataForTest(t *testing.T, c *Coordinator) error {
	t.Helper()
	if !c.ConsumerRecoveryRequirement().Pending() {
		return c.ReloadDistributedConsumerMetadata()
	}
	h := c.topicHandler.(*metadataReplayHandler)
	release, err := c.BeginConsumerMetadataRecovery(context.Background())
	if err != nil {
		return err
	}
	defer release()
	reader := &strictReplayReader{count: 4, messages: h.messages, first: h.starts}
	p, err := c.PrepareFullConsumerMetadataReplay(reader)
	if errors.Is(err, ErrConsumerMetadataBootstrapUnknown) {
		p, err = c.PrepareStartupConsumerMetadataReplay(reader)
	}
	if err != nil {
		c.setRecoveryFailure(err)
		return err
	}
	if err = c.ApplyFullConsumerMetadataReplay(p); err != nil {
		return err
	}
	return c.CompleteConsumerRecovery(c.ConsumerRecoveryRequirement().RequiredGeneration)
}

type failingMigrationReplayHandler struct {
	metadataReplayHandler
}

type pausedMetadataReplayHandler struct {
	metadataReplayHandler
	scanned chan struct{}
	resume  chan struct{}
}

func (*failingMigrationReplayHandler) ConsumerMetadataMigrationRecords() ([]ConsumerMetadataRecord, bool, error) {
	return nil, false, fmt.Errorf("migration unavailable")
}

func (h *metadataReplayHandler) Publish(string, *types.Message) error       { return nil }
func (h *metadataReplayHandler) CreateTopic(string, int, bool, bool) error  { return nil }
func (h *metadataReplayHandler) ExistingPartitionCount(string) (int, error) { return 4, nil }
func (h *metadataReplayHandler) EarliestTopicOffset(_ string, partition int) (uint64, error) {
	return h.starts[partition], nil
}
func (h *metadataReplayHandler) ReadTopicPartition(_ string, partition int, offset uint64, max int) ([]types.Message, error) {
	var result []types.Message
	for _, message := range h.messages[partition] {
		if message.Offset < offset {
			continue
		}
		result = append(result, message)
		if len(result) == max {
			break
		}
	}
	return result, nil
}

func (h *pausedMetadataReplayHandler) ReadTopicPartition(topic string, partition int, offset uint64, max int) ([]types.Message, error) {
	if partition == 1 && h.scanned != nil {
		close(h.scanned)
		<-h.resume
	}
	return h.metadataReplayHandler.ReadTopicPartition(topic, partition, offset, max)
}

func TestDistributedRecoveryUsesCommittedOrderForLifecycleGenerations(t *testing.T) {
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "experiment-server", Topic: "commerce.experiment.events", PartitionCount: 1, Epoch: 1,
	}
	snapshot := func(generation uint64, member string) ConsumerMetadataRecord {
		return ConsumerMetadataRecord{
			Version: ConsumerMetadataRecordVersionLifecycle, Type: ConsumerMetadataRecordLifecycleSnapshot,
			Group: "experiment-server", Epoch: 1, Revision: generation,
			Lifecycle: &GroupLifecycleSnapshot{
				TopicName: "commerce.experiment.events", Generation: int(generation),
				Members: []GroupLifecycleMember{{ID: member, Assignments: []int{0}}}, Partitions: []int{0},
			},
		}
	}
	records := []ConsumerMetadataRecord{
		registration,
		snapshot(11, "first-11"), snapshot(12, "first-12"), snapshot(13, "first-13"),
		snapshot(11, "second-11"), snapshot(12, "second-12"), snapshot(13, "second-13"),
		snapshot(14, "latest"),
	}
	makeHandler := func(records []ConsumerMetadataRecord) *metadataReplayHandler {
		messages := make([]types.Message, 0, len(records))
		for offset, record := range records {
			messages = append(messages, encodedMetadataMessage(t, record, uint64(offset)))
		}
		return &metadataReplayHandler{messages: map[int][]types.Message{0: messages}}
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, makeHandler(records))
	require.NoError(t, err)
	t.Cleanup(recovered.Stop)
	require.True(t, recovered.RecoverySnapshot().Ready)
	require.Zero(t, recovered.RecoverySnapshot().CorruptRecords)
	require.Equal(t, 14, recovered.GetGeneration("experiment-server"))
	require.Equal(t, []int{0}, recovered.GetMemberAssignments("experiment-server", "latest"))

	latestRepeatedGeneration, err := NewCoordinatorWithRecovery(context.Background(), cfg, makeHandler(records[:len(records)-1]))
	require.NoError(t, err)
	t.Cleanup(latestRepeatedGeneration.Stop)
	require.True(t, latestRepeatedGeneration.RecoverySnapshot().Ready)
	require.Equal(t, 13, latestRepeatedGeneration.GetGeneration("experiment-server"))
	require.Empty(t, latestRepeatedGeneration.GetMemberAssignments("experiment-server", "first-13"))
	require.Equal(t, []int{0}, latestRepeatedGeneration.GetMemberAssignments("experiment-server", "second-13"))
}

func TestConsumerMetadataReplayRequiresMigrationForRetainedGap(t *testing.T) {
	handler := &metadataReplayHandler{starts: map[int]uint64{0: 42}}
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), config.DefaultConfig(), handler)
	require.ErrorContains(t, err, "starts at offset 42; explicit migration selection is required")
	require.False(t, coordinator.RecoverySnapshot().Ready)
	require.Equal(t, 1, coordinator.RecoverySnapshot().OrphanRecords)
	require.Empty(t, coordinator.ListGroups())
}

func TestDistributedRecoveryPreservesLegacyBestEffortReplay(t *testing.T) {
	first, err := json.Marshal(OffsetCommitMessage{
		Group: "workers", Topic: "events", Partition: 0, Offset: 7, Timestamp: time.Now(),
	})
	require.NoError(t, err)
	second, err := json.Marshal(OffsetCommitMessage{
		Group: "auditors", Topic: "audit", Partition: 1, Offset: 9, Timestamp: time.Now(),
	})
	require.NoError(t, err)

	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	handler := &metadataReplayHandler{
		starts: map[int]uint64{0: 42},
		messages: map[int][]types.Message{
			0: {
				{Offset: 42, Payload: "invalid legacy record"},
				{Offset: 43, Payload: string(first)},
			},
			1: {{Offset: 0, Payload: string(second)}},
		},
	}

	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	require.True(t, recovered.RecoverySnapshot().Ready)
	require.Equal(t, 1, recovered.RecoverySnapshot().CorruptRecords)
	offset, found := recovered.GetOffset("workers", "events", 0)
	require.True(t, found)
	require.Equal(t, uint64(7), offset)
	offset, found = recovered.GetOffset("auditors", "audit", 1)
	require.True(t, found)
	require.Equal(t, uint64(9), offset)
}

func TestDistributedRecoveryPreservesRaftOnlyGroupAndOffset(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, &metadataReplayHandler{})
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{"member-a": {0}}, Generation: 1,
			Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
			RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
		},
	}))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, []string{"workers"}, coordinator.ListGroups())
	require.Equal(t, uint64(11), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
	require.Equal(t, 1, coordinator.GetGeneration("workers"))
	require.Equal(t, []int{0}, coordinator.GetMemberAssignments("workers", "member-a"))
	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, uint64(11), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, []int{0}, coordinator.GetMemberAssignments("workers", "member-a"))
}

func TestDistributedRecoveryDoesNotReplaceNewerRaftGroupWithStaleOffsetSnapshot(t *testing.T) {
	stale := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
		Group: "workers", Topic: "orders", Epoch: 1, Revision: 1,
		Offsets: []OffsetItem{{Partition: 0, Offset: 4}}, Timestamp: time.Unix(1, 0).UTC(),
	}
	handler := &metadataReplayHandler{messages: map[int][]types.Message{0: {encodedMetadataMessage(t, stale, 0)}}}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{"member-a": {0}}, Generation: 1,
			Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
			RegistrationEpoch: 2, LastActivity: time.Unix(2, 0).UTC(),
		},
	}))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
	require.Equal(t, uint64(11), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, []int{0}, coordinator.GetMemberAssignments("workers", "member-a"))
}

func TestDistributedRecoveryMergesMultiTopicLegacyOffsetsWithRaftRegistration(t *testing.T) {
	messages := make([]types.Message, 0, 2)
	for index, item := range []struct {
		topic  string
		offset uint64
	}{{"orders", 13}, {"returns", 7}} {
		payload, err := json.Marshal(OffsetCommitMessage{
			Group: "workers", Topic: item.topic, Partition: 0, Offset: item.offset, Timestamp: time.Unix(2, 0).UTC(),
		})
		require.NoError(t, err)
		messages = append(messages, types.Message{Offset: uint64(index), Payload: string(payload)})
	}
	handler := &metadataReplayHandler{messages: map[int][]types.Message{0: messages}}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName:         subscriptionDisplayName([]string{"orders", "returns"}, ""),
			Topics:            []string{"orders", "returns"},
			TopicPartitions:   []TopicPartition{{Topic: "orders", Partition: 0}, {Topic: "returns", Partition: 0}},
			Members:           map[string][]int{},
			Offsets:           map[string]map[int]uint64{"orders": {0: 11}, "returns": {0: 9}},
			RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
		},
	}))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
	require.Equal(t, uint64(13), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, uint64(9), mustOffset(t, coordinator, "workers", "returns", 0))
}

func TestDistributedRecoveryRejectsMultiTopicLegacyOffsetsWithoutRegistration(t *testing.T) {
	messages := make([]types.Message, 0, 2)
	for index, topic := range []string{"orders", "returns"} {
		payload, err := json.Marshal(OffsetCommitMessage{
			Group: "workers", Topic: topic, Partition: 0, Offset: 1, Timestamp: time.Unix(1, 0).UTC(),
		})
		require.NoError(t, err)
		messages = append(messages, types.Message{Offset: uint64(index), Payload: string(payload)})
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{0: messages}})
	require.ErrorContains(t, err, "no durable registration")
	require.False(t, coordinator.RecoverySnapshot().Ready)
}

func TestDistributedRecoveryMergesLegacyOffsetWithoutLosingRaftRegistration(t *testing.T) {
	for _, test := range []struct {
		name         string
		legacyOffset uint64
		wantOffset   uint64
	}{
		{name: "newer legacy offset", legacyOffset: 13, wantOffset: 13},
		{name: "older legacy offset", legacyOffset: 9, wantOffset: 11},
	} {
		t.Run(test.name, func(t *testing.T) {
			legacy, err := json.Marshal(OffsetCommitMessage{
				Group: "workers", Topic: "orders", Partition: 0, Offset: test.legacyOffset, Timestamp: time.Unix(2, 0).UTC(),
			})
			require.NoError(t, err)
			handler := &metadataReplayHandler{messages: map[int][]types.Message{0: {{Offset: 0, Payload: string(legacy)}}}}
			cfg := config.DefaultConfig()
			cfg.EnabledDistribution = true
			coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, handler)
			require.NoError(t, err)
			t.Cleanup(coordinator.Stop)
			require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
				"workers": {
					TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{},
					Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
					RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
				},
			}))

			require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
			require.Equal(t, test.wantOffset, mustOffset(t, coordinator, "workers", "orders", 0))
			require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
		})
	}
}

func TestDistributedRecoveryRejectsLegacyOffsetsOutsideRaftRegistration(t *testing.T) {
	for _, test := range []struct {
		name      string
		topic     string
		partition int
		want      string
	}{
		{name: "topic", topic: "returns", partition: 0, want: "legacy offset topic"},
		{name: "partition", topic: "orders", partition: 1, want: "legacy offset partition"},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload, err := json.Marshal(OffsetCommitMessage{
				Group: "workers", Topic: test.topic, Partition: test.partition, Offset: 13, Timestamp: time.Unix(2, 0).UTC(),
			})
			require.NoError(t, err)
			cfg := config.DefaultConfig()
			cfg.EnabledDistribution = true
			coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, &metadataReplayHandler{
				messages: map[int][]types.Message{0: {{Offset: 0, Payload: string(payload)}}},
			})
			require.NoError(t, err)
			t.Cleanup(coordinator.Stop)
			require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
				"workers": {
					TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{},
					Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
					RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
				},
			}))

			require.ErrorContains(t, recoverDeferredMetadataForTest(t, coordinator), test.want)
			require.False(t, coordinator.RecoverySnapshot().Ready)
			require.Equal(t, uint64(11), coordinator.ExportState()["workers"].Offsets["orders"][0])
		})
	}
}

func TestDistributedRecoveryMergesLegacyOffsetIntoRaftGroupWithoutPriorCommit(t *testing.T) {
	payload, err := json.Marshal(OffsetCommitMessage{
		Group: "workers", Topic: "orders", Partition: 0, Offset: 13, Timestamp: time.Unix(2, 0).UTC(),
	})
	require.NoError(t, err)
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, &metadataReplayHandler{
		messages: map[int][]types.Message{0: {{Offset: 0, Payload: string(payload)}}},
	})
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{},
			RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
		},
	}))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, uint64(13), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
}

func TestDistributedRecoveryRepeatedLegacyOnlyReplay(t *testing.T) {
	payload, err := json.Marshal(OffsetCommitMessage{
		Group: "workers", Topic: "orders", Partition: 0, Offset: 13, Timestamp: time.Unix(2, 0).UTC(),
	})
	require.NoError(t, err)
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{
		messages: map[int][]types.Message{0: {{Offset: 0, Payload: string(payload)}}},
	})
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.Equal(t, uint64(13), mustOffset(t, coordinator, "workers", "orders", 0))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Equal(t, uint64(13), mustOffset(t, coordinator, "workers", "orders", 0))
	require.Equal(t, uint64(0), coordinator.GetRegistrationEpoch("workers"))
}

func TestDistributedRecoveryRejectsSameEpochTopicConflict(t *testing.T) {
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "returns", PartitionCount: 1, Epoch: 2, Timestamp: time.Unix(2, 0).UTC(),
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, &metadataReplayHandler{
		messages: map[int][]types.Message{0: {encodedMetadataMessage(t, registration, 0)}},
	})
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{},
			Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
			RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
		},
	}))

	require.ErrorContains(t, recoverDeferredMetadataForTest(t, coordinator), "restored Raft offset topic")
	require.False(t, coordinator.RecoverySnapshot().Ready)
	require.Equal(t, uint64(11), coordinator.ExportState()["workers"].Offsets["orders"][0])
}

func TestDistributedRecoveryDoesNotRegressSameEpochRaftOffset(t *testing.T) {
	for _, test := range []struct {
		name           string
		replayedOffset uint64
		wantOffset     uint64
	}{
		{name: "older replay", replayedOffset: 9, wantOffset: 11},
		{name: "newer replay", replayedOffset: 13, wantOffset: 13},
	} {
		t.Run(test.name, func(t *testing.T) {
			registration := ConsumerMetadataRecord{
				Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
				Group: "workers", Topic: "orders", PartitionCount: 1, Epoch: 2, Timestamp: time.Unix(1, 0).UTC(),
			}
			snapshot := ConsumerMetadataRecord{
				Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
				Group: "workers", Topic: "orders", Epoch: 2, Revision: 1,
				Offsets: []OffsetItem{{Partition: 0, Offset: test.replayedOffset}}, Timestamp: time.Unix(2, 0).UTC(),
			}
			cfg := config.DefaultConfig()
			cfg.EnabledDistribution = true
			coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, &metadataReplayHandler{
				messages: map[int][]types.Message{0: {encodedMetadataMessage(t, registration, 0), encodedMetadataMessage(t, snapshot, 1)}},
			})
			require.NoError(t, err)
			t.Cleanup(coordinator.Stop)
			require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
				"workers": {
					TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{"member-a": {0}}, Generation: 1,
					Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
					RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
				},
			}))

			require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
			require.Equal(t, test.wantOffset, mustOffset(t, coordinator, "workers", "orders", 0))
			require.Equal(t, []int{0}, coordinator.GetMemberAssignments("workers", "member-a"))
			require.Equal(t, uint64(1), coordinator.ExportState()["workers"].OffsetRevisions["orders"])
		})
	}
}

func TestDistributedRecoveryDoesNotResurrectRaftGroupAfterTombstone(t *testing.T) {
	tombstone := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordTombstone,
		Group: "workers", Epoch: 3, Timestamp: time.Unix(2, 0).UTC(),
	}
	handler := &metadataReplayHandler{messages: map[int][]types.Message{0: {encodedMetadataMessage(t, tombstone, 0)}}}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	t.Cleanup(coordinator.Stop)
	require.NoError(t, coordinator.ImportState(map[string]*GroupStateSnapshot{
		"workers": {
			TopicName: "orders", Partitions: []int{0}, Members: map[string][]int{},
			Offsets:           map[string]map[int]uint64{"orders": {0: 11}},
			RegistrationEpoch: 2, LastActivity: time.Unix(1, 0).UTC(),
		},
	}))

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Nil(t, coordinator.GetGroup("workers"))
	require.Equal(t, uint64(3), coordinator.ExportState()["workers"].RegistrationEpoch)
	require.True(t, coordinator.ExportState()["workers"].Deleted)
}

func TestDistributedRecoverySkipsMismatchedKeysAndNegativeLegacyPartitions(t *testing.T) {
	record := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "events", PartitionCount: 1, Epoch: 1, Timestamp: time.Unix(1, 0).UTC(),
	}
	mismatched := encodedMetadataMessage(t, record, 0)
	mismatched.Key = "wrong-key"
	negative, err := json.Marshal(OffsetCommitMessage{
		Group: "legacy", Topic: "events", Partition: -1, Offset: 7, Timestamp: time.Unix(2, 0).UTC(),
	})
	require.NoError(t, err)
	valid, err := json.Marshal(OffsetCommitMessage{
		Group: "legacy", Topic: "events", Partition: 0, Offset: 9, Timestamp: time.Unix(3, 0).UTC(),
	})
	require.NoError(t, err)

	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{
		0: {mismatched, {Offset: 1, Payload: string(negative)}, {Offset: 2, Payload: string(valid)}},
	}})
	require.NoError(t, err)
	require.Equal(t, 2, recovered.RecoverySnapshot().CorruptRecords)
	offset, found := recovered.GetOffset("legacy", "events", 0)
	require.True(t, found)
	require.Equal(t, uint64(9), offset)
}

func TestCoordinatorRecoveryRecordsMigrationProviderFailure(t *testing.T) {
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), config.DefaultConfig(), &failingMigrationReplayHandler{})
	require.ErrorContains(t, err, "migration unavailable")
	status := coordinator.RecoverySnapshot()
	require.False(t, status.Ready)
	require.Contains(t, status.Failure, "load consumer metadata migration")
}

func TestDistributedRecoveryUsesLatestVersionedMultiTopicSnapshots(t *testing.T) {
	recordA := ConsumerMetadataRecord{Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot, Group: "workers", Topic: "orders", Epoch: 3, Revision: 2, Offsets: []OffsetItem{{Partition: 0, Offset: 8}}, Timestamp: time.Unix(2, 0).UTC()}
	recordB := ConsumerMetadataRecord{Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot, Group: "workers", Topic: "payments", Epoch: 3, Revision: 1, Offsets: []OffsetItem{{Partition: 0, Offset: 5}}, Timestamp: time.Unix(3, 0).UTC()}
	staleA := recordA
	staleA.Revision = 1
	staleA.Offsets = []OffsetItem{{Partition: 0, Offset: 4}}

	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	handler := &metadataReplayHandler{messages: map[int][]types.Message{
		0: {encodedMetadataMessage(t, staleA, 0)},
		1: {encodedMetadataMessage(t, recordB, 0)},
		2: {encodedMetadataMessage(t, recordA, 0)},
	}}
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	orders, ok := recovered.GetOffset("workers", "orders", 0)
	require.True(t, ok)
	require.Equal(t, uint64(8), orders)
	payments, ok := recovered.GetOffset("workers", "payments", 0)
	require.True(t, ok)
	require.Equal(t, uint64(5), payments)
	require.Equal(t, uint64(3), recovered.GetRegistrationEpoch("workers"))
}

func TestDistributedLifecycleSnapshotsRecoverGenerationAndAssignments(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	writerHandler := &metadataReplayHandler{}
	writer, err := NewCoordinatorWithRecovery(context.Background(), cfg, writerHandler)
	require.NoError(t, err)

	var records []ConsumerMetadataRecord
	writer.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
		records = append(records, record)
		return nil
	})
	require.NoError(t, writer.RegisterGroup("orders", "workers", 4))
	_, err = writer.AddConsumer("workers", "member-a")
	require.NoError(t, err)
	_, err = writer.AddConsumer("workers", "member-b")
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.Equal(t, ConsumerMetadataRecordRegistration, records[0].Type)
	require.Equal(t, ConsumerMetadataRecordLifecycleSnapshot, records[1].Type)
	require.Equal(t, ConsumerMetadataRecordLifecycleSnapshot, records[2].Type)
	require.Equal(t, uint64(2), records[2].Revision)
	require.False(t, records[2].Lifecycle.LastActivity.IsZero())

	messages := make([]types.Message, 0, len(records))
	for offset, record := range records {
		messages = append(messages, encodedMetadataMessage(t, record, uint64(offset)))
	}
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{0: messages}})
	require.NoError(t, err)
	require.Equal(t, 2, recovered.GetGeneration("workers"))
	require.Equal(t, []int{0, 1}, recovered.GetMemberAssignments("workers", "member-a"))
	require.Equal(t, []int{2, 3}, recovered.GetMemberAssignments("workers", "member-b"))
	require.False(t, recovered.GetGroup("workers").LastActivity.IsZero())
}

func TestDistributedLifecycleRecoveryUsesLaterCommittedSnapshotForReusedGeneration(t *testing.T) {
	const (
		group = "settlement-workers"
		topic = "settlement.events"
	)
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: group, Topic: topic, PartitionCount: 1, Epoch: 1, Timestamp: time.Unix(1, 0).UTC(),
	}
	lifecycle := func(generation int, member string, timestamp int64) ConsumerMetadataRecord {
		members := []GroupLifecycleMember(nil)
		if member != "" {
			members = []GroupLifecycleMember{{ID: member, Assignments: []int{0}}}
		}
		observedAt := time.Unix(timestamp, 0).UTC()
		return ConsumerMetadataRecord{
			Version: ConsumerMetadataRecordVersionLifecycle, Type: ConsumerMetadataRecordLifecycleSnapshot,
			Group: group, Epoch: 1, Revision: uint64(generation), Timestamp: observedAt,
			Lifecycle: &GroupLifecycleSnapshot{
				TopicName: topic, Generation: generation, Members: members, Partitions: []int{0},
				LastActivity: observedAt, LastRebalance: observedAt,
			},
		}
	}

	// This is the observed failure shape. A stale coordinator temporarily
	// wrote lower generations after 30864, then the durable log advanced back
	// to 30864 with a different member. The later committed record at offset 6
	// is the authoritative full lifecycle snapshot for that generation.
	records := []ConsumerMetadataRecord{
		registration,
		lifecycle(30864, "member-before-recovery", 2),
		lifecycle(30768, "stale-member", 3),
		lifecycle(30861, "replacement-a", 4),
		lifecycle(30862, "replacement-a", 5),
		lifecycle(30863, "", 6),
		lifecycle(30864, "member-after-recovery", 7),
	}
	messages := make([]types.Message, 0, len(records))
	for offset, record := range records {
		messages = append(messages, encodedMetadataMessage(t, record, uint64(offset)))
	}

	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{
		messages: map[int][]types.Message{2: messages},
	})
	require.NoError(t, err)
	t.Cleanup(recovered.Stop)
	require.Equal(t, 30864, recovered.GetGeneration(group))
	require.Empty(t, recovered.GetMemberAssignments(group, "member-before-recovery"))
	require.Equal(t, []int{0}, recovered.GetMemberAssignments(group, "member-after-recovery"))

	recovered.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error { return nil })
	_, err = recovered.AddConsumer(group, "next-member")
	require.NoError(t, err)
	require.Equal(t, 30865, recovered.GetGeneration(group))
}

func TestDistributedLifecycleRecoveryRejectsReusedGenerationAcrossPartitions(t *testing.T) {
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "orders", PartitionCount: 1, Epoch: 1,
	}
	first := validLifecycleRecord()
	first.Group = registration.Group
	first.Epoch = registration.Epoch
	first.Revision = 12
	first.Lifecycle.Generation = 12
	first.Lifecycle.TopicName = registration.Topic
	first.Lifecycle.Members = []GroupLifecycleMember{{ID: "member-a", Assignments: []int{0}}}
	later := first
	later.Lifecycle = cloneLifecycle(first.Lifecycle)
	later.Lifecycle.Members = []GroupLifecycleMember{{ID: "member-b", Assignments: []int{0}}}
	latestOnOriginalPartition := first
	latestOnOriginalPartition.Lifecycle = cloneLifecycle(first.Lifecycle)
	latestOnOriginalPartition.Lifecycle.Members = []GroupLifecycleMember{{ID: "member-c", Assignments: []int{0}}}

	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{
		messages: map[int][]types.Message{
			0: {
				encodedMetadataMessage(t, registration, 0),
				encodedMetadataMessage(t, first, 1),
				encodedMetadataMessage(t, latestOnOriginalPartition, 2),
			},
			1: {encodedMetadataMessage(t, later, 0)},
		},
	})
	require.ErrorContains(t, err, "conflicting lifecycle snapshots")
	require.False(t, coordinator.RecoverySnapshot().Ready)
}

func TestDistributedLifecycleRecoveryBackfillsLegacyLastActivity(t *testing.T) {
	activity := time.Unix(42, 0).UTC()
	record := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersionLifecycle, Type: ConsumerMetadataRecordLifecycleSnapshot,
		Group: "workers", Epoch: 1, Revision: 1,
		Lifecycle: &GroupLifecycleSnapshot{
			TopicName: "orders", Generation: 1, Members: []GroupLifecycleMember{{ID: "member-a"}},
			Partitions: []int{0}, LastRebalance: activity,
		},
		Timestamp: activity,
	}
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "orders", PartitionCount: 1, Epoch: 1, Timestamp: activity.Add(-time.Second),
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{
		0: {encodedMetadataMessage(t, registration, 0), encodedMetadataMessage(t, record, 1)},
	}})
	require.NoError(t, err)
	require.Equal(t, activity, recovered.GetGroup("workers").LastActivity)
}

func TestDistributedReloadDoesNotTransferMembershipWhenRegistrationChanged(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	handler := &metadataReplayHandler{}
	coordinator, err := NewCoordinatorWithRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	coordinator.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error { return nil })
	require.NoError(t, coordinator.RegisterGroup("orders", "workers", 1))
	_, err = coordinator.AddConsumer("workers", "member-a")
	require.NoError(t, err)

	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "orders", PartitionCount: 1, Epoch: 2, Timestamp: time.Unix(2, 0).UTC(),
	}
	staleLifecycle := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersionLifecycle, Type: ConsumerMetadataRecordLifecycleSnapshot,
		Group: "workers", Epoch: 1, Revision: 1,
		Lifecycle: &GroupLifecycleSnapshot{TopicName: "orders", Generation: 1, Members: []GroupLifecycleMember{{ID: "stale-member"}}, Partitions: []int{0}},
		Timestamp: time.Unix(1, 0).UTC(),
	}
	handler.messages = map[int][]types.Message{0: {encodedMetadataMessage(t, staleLifecycle, 0), encodedMetadataMessage(t, registration, 1)}}

	require.NoError(t, recoverDeferredMetadataForTest(t, coordinator))
	require.Zero(t, coordinator.GetGeneration("workers"))
	require.Empty(t, coordinator.GetMemberAssignments("workers", "member-a"))
	require.Equal(t, uint64(2), coordinator.GetRegistrationEpoch("workers"))
}

func TestDistributedRecoveryPrefersVersionedSnapshotOverLegacyOffsets(t *testing.T) {
	legacy, err := json.Marshal(OffsetCommitMessage{
		Group: "workers", Topic: "events", Partition: 0, Offset: 4, Timestamp: time.Unix(1, 0).UTC(),
	})
	require.NoError(t, err)
	versioned := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
		Group: "workers", Topic: "events", Epoch: 3, Revision: 1,
		Offsets: []OffsetItem{{Partition: 0, Offset: 12}}, Timestamp: time.Unix(2, 0).UTC(),
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{
		0: {{Offset: 0, Payload: string(legacy)}, encodedMetadataMessage(t, versioned, 1)},
	}})
	require.NoError(t, err)
	offset, found := recovered.GetOffset("workers", "events", 0)
	require.True(t, found)
	require.Equal(t, uint64(12), offset)
	require.Equal(t, uint64(3), recovered.GetRegistrationEpoch("workers"))
}

func TestDistributedLifecycleAppendFailureDoesNotAdvanceGeneration(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	c, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{})
	require.NoError(t, err)
	c.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error { return nil })
	require.NoError(t, c.RegisterGroup("orders", "workers", 2))
	c.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
		if record.Type == ConsumerMetadataRecordLifecycleSnapshot {
			return fmt.Errorf("append unavailable")
		}
		return nil
	})
	_, err = c.AddConsumer("workers", "member-a")
	require.ErrorContains(t, err, "append unavailable")
	require.Equal(t, 0, c.GetGeneration("workers"))
	require.Empty(t, c.GetMemberAssignments("workers", "member-a"))
}

func TestConsumerMetadataReplayIsDeterministicAcrossPartitions(t *testing.T) {
	registration := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
		Group: "workers", Topic: "events", PartitionCount: 2, Epoch: 1, Timestamp: time.Unix(1, 0).UTC(),
	}
	revision1 := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
		Group: "workers", Topic: "events", Epoch: 1, Revision: 1,
		Offsets: []OffsetItem{{Partition: 0, Offset: 7}}, Timestamp: time.Unix(2, 0).UTC(),
	}
	revision2 := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
		Group: "workers", Topic: "events", Epoch: 1, Revision: 2,
		Offsets: []OffsetItem{{Partition: 0, Offset: 11}}, Timestamp: time.Unix(3, 0).UTC(),
	}
	handler := &metadataReplayHandler{messages: map[int][]types.Message{
		0: {encodedMetadataMessage(t, revision2, 0)},
		2: {encodedMetadataMessage(t, revision1, 0)},
		3: {encodedMetadataMessage(t, registration, 0)},
	}}

	coordinator, err := NewCoordinatorWithRecovery(context.Background(), config.DefaultConfig(), handler)
	require.NoError(t, err)
	offset, found := coordinator.GetOffset("workers", "events", 0)
	require.True(t, found)
	require.Equal(t, uint64(11), offset)
	require.True(t, coordinator.RecoverySnapshot().Ready)
}

func TestConsumerMetadataReplayRejectsRegressionAndDroppedKeys(t *testing.T) {
	tests := []struct {
		name     string
		first    []OffsetItem
		second   []OffsetItem
		contains string
	}{
		{name: "regression", first: []OffsetItem{{Partition: 0, Offset: 10}}, second: []OffsetItem{{Partition: 0, Offset: 9}}, contains: "offset regression during replay"},
		{name: "dropped key", first: []OffsetItem{{Partition: 0, Offset: 10}, {Partition: 1, Offset: 4}}, second: []OffsetItem{{Partition: 0, Offset: 11}}, contains: "dropped committed key"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			registration := ConsumerMetadataRecord{
				Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordRegistration,
				Group: "workers", Topic: "events", PartitionCount: 2, Epoch: 1, Timestamp: time.Unix(1, 0).UTC(),
			}
			first := ConsumerMetadataRecord{
				Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
				Group: "workers", Topic: "events", Epoch: 1, Revision: 1, Offsets: test.first, Timestamp: time.Unix(2, 0).UTC(),
			}
			second := ConsumerMetadataRecord{
				Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
				Group: "workers", Topic: "events", Epoch: 1, Revision: 2, Offsets: test.second, Timestamp: time.Unix(3, 0).UTC(),
			}
			handler := &metadataReplayHandler{messages: map[int][]types.Message{
				0: {encodedMetadataMessage(t, registration, 0), encodedMetadataMessage(t, first, 1), encodedMetadataMessage(t, second, 2)},
			}}

			coordinator, err := NewCoordinatorWithRecovery(context.Background(), config.DefaultConfig(), handler)
			require.ErrorContains(t, err, test.contains)
			require.False(t, coordinator.RecoverySnapshot().Ready)
			require.Equal(t, 1, coordinator.RecoverySnapshot().CorruptRecords)
			require.Empty(t, coordinator.ListGroups(), "failed replay must not expose a partial broker state")
		})
	}
}

func TestDistributedReplayPreservesCommitCompletedDuringScan(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	handler := &pausedMetadataReplayHandler{metadataReplayHandler: metadataReplayHandler{messages: make(map[int][]types.Message)}}
	c, err := NewCoordinatorWithRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	t.Cleanup(c.Stop)
	c.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
		handler.messages[0] = append(handler.messages[0], encodedMetadataMessage(t, record, uint64(len(handler.messages[0]))))
		return nil
	})
	require.NoError(t, c.RegisterGroup("orders", "workers", 1))
	_, err = c.AddConsumer("workers", "member-a")
	require.NoError(t, err)
	require.NoError(t, c.ValidateAndCommit("workers", "orders", 0, 10, 1, "member-a"))

	handler.scanned = make(chan struct{})
	handler.resume = make(chan struct{})
	finished := make(chan error, 1)
	go func() { finished <- c.ReloadDistributedConsumerMetadata() }()
	select {
	case <-handler.scanned:
	case <-time.After(5 * time.Second):
		t.Fatal("replay did not finish reading partition zero")
	}
	require.NoError(t, c.ValidateAndCommit("workers", "orders", 0, 20, 1, "member-a"))
	close(handler.resume)
	require.NoError(t, <-finished)
	require.Equal(t, uint64(20), mustOffset(t, c, "workers", "orders", 0))
	require.Equal(t, uint64(2), c.GetGroup("workers").OffsetRevisions["orders"])
}

func TestLegacyOffsetOnlyGroupPersistsRegistrationBeforeLifecycle(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	record := ConsumerMetadataRecord{
		Version: ConsumerMetadataRecordVersion, Type: ConsumerMetadataRecordOffsetSnapshot,
		Group: "workers", Topic: "orders", Epoch: 3, Revision: 1,
		Offsets: []OffsetItem{{Partition: 0, Offset: 12}}, Timestamp: time.Unix(1, 0).UTC(),
	}
	handler := &metadataReplayHandler{messages: map[int][]types.Message{0: {encodedMetadataMessage(t, record, 0)}}}
	c, err := NewCoordinatorWithRecovery(context.Background(), cfg, handler)
	require.NoError(t, err)
	t.Cleanup(c.Stop)
	require.True(t, c.GetGroup("workers").RegistrationInferred)
	_, err = c.AddConsumer("workers", "member-before-registration")
	require.ErrorContains(t, err, "requires durable registration")

	snapshotCopy := NewCoordinator(context.Background(), config.DefaultConfig(), &DummyPublisher{})
	t.Cleanup(snapshotCopy.Stop)
	require.NoError(t, snapshotCopy.ImportState(c.ExportState()))
	require.True(t, snapshotCopy.GetGroup("workers").RegistrationInferred)
	c.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error {
		return errors.New("metadata writer unavailable")
	})
	require.ErrorContains(t, c.RegisterGroup("orders", "workers", 1), "metadata writer unavailable")
	require.True(t, c.GetGroup("workers").RegistrationInferred)
	require.Equal(t, uint64(12), mustOffset(t, c, "workers", "orders", 0))

	c.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
		handler.messages[0] = append(handler.messages[0], encodedMetadataMessage(t, record, uint64(len(handler.messages[0]))))
		return nil
	})

	require.NoError(t, c.RegisterGroup("orders", "workers", 1))
	require.False(t, c.GetGroup("workers").RegistrationInferred)
	_, err = c.AddConsumer("workers", "member-a")
	require.NoError(t, err)
	require.NoError(t, c.ReloadDistributedConsumerMetadata())
	require.Equal(t, 1, c.GetGeneration("workers"))
	require.Contains(t, c.GetGroup("workers").Members, "member-a")
	require.Equal(t, uint64(12), mustOffset(t, c, "workers", "orders", 0))
}

func encodedMetadataMessage(t *testing.T, record ConsumerMetadataRecord, offset uint64) types.Message {
	t.Helper()
	payload, key, err := encodeConsumerMetadataRecord(record)
	require.NoError(t, err)
	return types.Message{Offset: offset, Key: key, Payload: string(payload)}
}
