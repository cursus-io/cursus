package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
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
