package controller

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryReadBudgetYieldsAndCancels(t *testing.T) {
	for _, tc := range []struct {
		name    string
		records int64
		bytes   int64
	}{
		{name: "records", records: 1, bytes: 1 << 20},
		{name: "bytes", records: 1 << 20, bytes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			budget := consumerHistoryReadBudget{recordsPerSecond: tc.records, bytesPerSecond: tc.bytes}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- budget.wait(ctx, []types.Message{{Payload: "data"}}) }()
			select {
			case err := <-done:
				t.Fatalf("scan budget failed to yield: %v", err)
			case <-time.After(30 * time.Millisecond):
			}
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("scan budget ignored cancellation")
			}
		})
	}
}

func historyFrameReadBytes(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "cursus_recovery_work_total" {
			continue
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["stage"] == "consumer_frames" && labels["unit"] == "read_bytes" {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestConsumerHistoryRawPageBoundsBytes(t *testing.T) {
	h, state, p := idleConsumerHistoryFixture(t, 1)
	first := p.NextOffset()
	for i := range 3 {
		require.NoError(t, p.ReplicaAppend([]types.Message{{Offset: first + uint64(i), Payload: strings.Repeat("x", consumerHistoryScanPageBytes*3/4)}}))
	}
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(first+3))
	metadata := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	metadata.CommittedHWM = first + 3
	applyProjectionMetadata(t, state, 0, metadata)
	cut, err := state.ConsumerMetadataRecoverySnapshot()
	require.NoError(t, err)
	plan, err := h.prepareConsumerRecoveryPlan(context.Background(), cut, -1, false)
	require.NoError(t, err)
	defer plan.close()
	source := newConsumerHistoryPagedSource(context.Background(), h, plan)
	before := historyFrameReadBytes(t)
	page, err := source.ReadRawConsumerMetadataIndex(0, first, 128)
	require.NoError(t, err)
	require.Equal(t, 1, len(page), "the byte limit must apply before loading a whole record-count page")
	require.LessOrEqual(t, historyFrameReadBytes(t)-before, float64(consumerHistoryScanPageBytes+4))
	for next := first + 1; next < first+3; next++ {
		page, err = source.ReadRawConsumerMetadataIndex(0, next, 128)
		require.NoError(t, err)
		require.Equal(t, 1, len(page))
		require.Equal(t, next, page[0].Offset)
	}
	before = historyFrameReadBytes(t)
	page, err = source.ReadRawConsumerMetadataIndex(0, first+3, 128)
	require.NoError(t, err)
	require.Empty(t, page)
	require.Equal(t, before, historyFrameReadBytes(t), "an exhausted cut must not reread its tail")
}

func TestConsumerHistoryPagesStopAfterInvalidation(t *testing.T) {
	for _, raw := range []bool{false, true} {
		for _, change := range []string{"authority", "topology", "source"} {
			t.Run(fmt.Sprintf("raw=%t/%s", raw, change), func(t *testing.T) {
				h, state, p := idleConsumerHistoryFixture(t, 64)
				ctx := context.Background()
				metadata, err := state.ConsumerMetadataRecoverySnapshot()
				require.NoError(t, err)
				plan, err := h.prepareConsumerRecoveryPlan(ctx, metadata, -1, false)
				require.NoError(t, err)
				defer plan.close()
				source := newConsumerHistoryPagedSource(ctx, h, plan)
				authority, err := h.Coordinator.TryCaptureConsumerHistoryAuthority()
				require.NoError(t, err)
				source.authority = &authority
				_, err = source.ConsumerMetadataIndexIdentity(0)
				require.NoError(t, err)
				read := func() error {
					if raw {
						_, err := source.ReadRawConsumerMetadataIndex(0, 0, 16)
						return err
					}
					_, err := source.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 0, 0, 16)
					return err
				}
				require.NoError(t, read())
				switch change {
				case "authority":
					require.NoError(t, h.Coordinator.RegisterGroupFromFSM("orders", "new-baseline", 1))
				case "topology":
					current := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
					current.LeaderEpoch++
					applyProjectionMetadata(t, state, 0, current)
				case "source":
					end := p.NextOffset()
					require.NoError(t, p.ReplicaAppend([]types.Message{{Offset: end, Payload: "uncommitted"}}))
					p.FlushDisk()
					require.NoError(t, p.TruncateReplicaTail(end))
				}
				before := historyFrameReadBytes(t)
				err = read()
				require.ErrorContains(t, err, change+" changed before page read")
				require.Equal(t, before, historyFrameReadBytes(t), "discard obsolete work before its next disk page")
			})
		}
	}
}

func TestConsumerHistoryPagesKeepCapturedCutAcrossAppend(t *testing.T) {
	h, state, p := idleConsumerHistoryFixture(t, 64)
	ctx := context.Background()
	metadata, err := state.ConsumerMetadataRecoverySnapshot()
	require.NoError(t, err)
	plan, err := h.prepareConsumerRecoveryPlan(ctx, metadata, -1, false)
	require.NoError(t, err)
	defer plan.close()
	source := newConsumerHistoryPagedSource(ctx, h, plan)
	authority, err := h.Coordinator.TryCaptureConsumerHistoryAuthority()
	require.NoError(t, err)
	source.authority = &authority
	_, err = source.ConsumerMetadataIndexIdentity(0)
	require.NoError(t, err)
	end := p.NextOffset()
	record := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordRegistration, Group: "appended", Topic: "orders", Epoch: 1, PartitionCount: 1}
	require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, record, end)}))
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(end+1))
	current := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	current.CommittedHWM = end + 1
	applyProjectionMetadata(t, state, 0, current)
	for _, raw := range []bool{false, true} {
		var page []types.Message
		if raw {
			page, err = source.ReadRawConsumerMetadataIndex(0, end-1, 16)
		} else {
			page, err = source.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 0, end-1, 16)
		}
		require.NoError(t, err, "an ordinary append must not restart certification")
		require.Len(t, page, 1)
		require.Equal(t, end-1, page[0].Offset)
	}
}

func TestConsumerHistoryPublicationWaitsForReplicaWithoutRescanning(t *testing.T) {
	h, state, p := idleConsumerHistoryFixture(t, 64)
	ctx := context.Background()
	end := p.NextOffset()
	offsets := make([]coordinator.OffsetItem, 64)
	for i := range offsets {
		offsets[i] = coordinator.OffsetItem{Partition: i, Offset: 43}
	}
	record := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordOffsetSnapshot, Group: "idle-000000", Topic: "orders", Epoch: 1, Revision: 2, Offsets: offsets}
	require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, record, end)}))
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(end+1))
	current := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	current.CommittedHWM = end + 1
	applyProjectionMetadata(t, state, 0, current)
	metadata, err := state.ConsumerMetadataRecoverySnapshot()
	require.NoError(t, err)
	plan, err := h.prepareConsumerRecoveryPlan(ctx, metadata, -1, false)
	require.NoError(t, err)
	defer plan.close()
	var segments []disk.ConsumerHistorySegment
	require.NoError(t, p.WithReadView(func(view *topic.PartitionReadView) (err error) {
		segments, err = view.ConsumerHistorySegments(ctx, end+1)
		return err
	}))
	require.NotEmpty(t, segments)
	first, last := segments[0].Range()
	work, err := h.Coordinator.TryCaptureConsumerHistoryWork()
	require.NoError(t, err)
	source := newConsumerHistoryPagedSource(ctx, h, plan)
	certificate, err := work.Prepare(source, 0, first, last)
	require.NoError(t, err)
	require.Positive(t, certificate.RemovalCount())
	// The writer has appended a record whose commit decision has not applied.
	// No rewrite is eligible until the exact replica gate passes again.
	concurrent := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordRegistration, Group: "concurrent", Topic: "orders", Epoch: 1, PartitionCount: 1}
	require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, concurrent, end+1)}))
	p.FlushDisk()
	allowed, reason := h.distributedCompactionAllowed(config.ConsumerOffsetsTopicName, 0)
	require.False(t, allowed)
	require.Equal(t, "replica_not_caught_up", reason)
	committed := make(chan error, 1)
	go func() {
		time.Sleep(150 * time.Millisecond)
		if err := p.ApplyReplicaHWM(end + 2); err != nil {
			committed <- err
			return
		}
		m := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
		m.CommittedHWM = end + 2
		applyProjectionMetadata(t, state, 0, m)
		committed <- nil
	}()
	before := historyFrameReadBytes(t)
	result, publishErr := h.publishConsumerHistorySegment(ctx, plan, 0, segments[0], certificate, nil)
	require.NoError(t, <-committed)
	require.NoError(t, publishErr)
	require.Positive(t, result.RecordsRemoved)
	require.Equal(t, before, historyFrameReadBytes(t), "retry publication without another certification scan")
}

func TestConsumerHistoryPageDoesNotWaitForOtherPartition(t *testing.T) {
	h, state, _ := idleConsumerHistoryFixture(t, 64)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	metadata, err := state.ConsumerMetadataRecoverySnapshot()
	require.NoError(t, err)
	plan, err := h.prepareConsumerRecoveryPlan(ctx, metadata, -1, false)
	require.NoError(t, err)
	defer plan.close()
	source := newConsumerHistoryPagedSource(ctx, h, plan)
	other, err := h.TopicManager.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(1)
	require.NoError(t, err)
	entered, release, installed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		installed <- other.WithConsumerHistoryInstallation(context.Background(), func(*topic.PartitionReadView, func(disk.ConsumerHistorySegment, disk.ConsumerHistoryRemovalCertificate) (disk.CompactionResult, error)) error {
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case err := <-installed:
		t.Fatalf("other partition installation: %v", err)
	case <-time.After(time.Second):
		close(release)
		t.Fatal("other partition did not acquire its own gate")
	}
	read := make(chan error, 1)
	go func() {
		_, err := source.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 0, 0, 16)
		read <- err
	}()
	var readErr error
	select {
	case readErr = <-read:
	case <-time.After(time.Second):
		readErr = fmt.Errorf("partition 0 page waited for partition 1 visibility")
	}
	close(release)
	require.NoError(t, <-installed)
	require.NoError(t, readErr)
}
