package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestRetryablePublishHandoffRequiresSameLifecycleAndExactIdempotentRequest(t *testing.T) {
	before := clusterController.PartitionReplicationSnapshot{Leader: "old", LeaderEpoch: 7, LifecycleEpoch: 3, PartitionCount: 1}
	for _, tc := range []struct {
		name   string
		change func(*types.MessageCommand, *fsm.PartitionMetadata, *topic.Definition)
		want   bool
	}{
		{"new leader same instance", func(*types.MessageCommand, *fsm.PartitionMetadata, *topic.Definition) {}, true},
		{"nonidempotent", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) { c.IsIdempotent = false }, false},
		{"changed instance", func(_ *types.MessageCommand, _ *fsm.PartitionMetadata, d *topic.Definition) { d.InstanceID = "other" }, false},
		{"changed lifecycle", func(_ *types.MessageCommand, m *fsm.PartitionMetadata, d *topic.Definition) {
			m.LifecycleEpoch++
			d.LifecycleEpoch++
		}, false},
		{"same epoch", func(_ *types.MessageCommand, m *fsm.PartitionMetadata, _ *topic.Definition) { m.LeaderEpoch = 7 }, false},
		{"changed partition count", func(_ *types.MessageCommand, m *fsm.PartitionMetadata, _ *topic.Definition) { m.PartitionCount++ }, false},
		{"consumer route", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) {
			c.ConsumerRoute = &types.ConsumerMetadataRoute{}
		}, false},
		{"internal offsets", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) {
			c.Topic = "__consumer_offsets"
		}, false},
		{"transactional", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) {
			c.Messages[0].TransactionalID = "txn"
		}, false},
		{"no sequence", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) { c.Messages[0].SeqNum = 0 }, false},
		{"not all acks", func(c *types.MessageCommand, _ *fsm.PartitionMetadata, _ *topic.Definition) { c.Acks = "1" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := types.MessageCommand{Topic: "orders", IsIdempotent: true, Acks: "all", Messages: []types.Message{{ProducerID: "p", Epoch: 1, SeqNum: 1}}}
			current := fsm.PartitionMetadata{Leader: "new", LeaderEpoch: 8, LifecycleEpoch: 3, PartitionCount: 1}
			definition := topic.Definition{InstanceID: "instance", LifecycleEpoch: 3}
			tc.change(&command, &current, &definition)
			retry, _ := publishHandoffDecision(command, before, "instance", &current, &definition)
			require.Equal(t, tc.want, retry)
		})
	}
}

func TestPartitionPreparationErrorReportsOnlyPreAppendRecoveryAsRetryable(t *testing.T) {
	ch, _ := newTestHandler(t)
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("%w: moved", clusterController.ErrPartitionLeaderFenced)), "NOT_PARTITION_LEADER outcome=not_accepted")
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("%w: loading", errPartitionPreparationPending)), "partition_recovery_pending outcome=not_accepted")
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("stale topic lifecycle epoch")), "broker_error")
}

func TestPublishHandoffWaitsForRemoteFenceToApplyLocally(t *testing.T) {
	before := clusterController.PartitionReplicationSnapshot{Leader: "old", LeaderEpoch: 7, LifecycleEpoch: 3, PartitionCount: 1}
	command := types.MessageCommand{Topic: "orders", IsIdempotent: true, Acks: "all", Messages: []types.Message{{ProducerID: "p", Epoch: 1, SeqNum: 1}}}
	for _, tc := range []struct {
		name   string
		change func(*fsm.PartitionMetadata, *topic.Definition)
		want   bool
	}{
		{"new same-lifecycle leader", func(m *fsm.PartitionMetadata, _ *topic.Definition) { m.Leader, m.LeaderEpoch = "new", 8 }, true},
		{"new topic instance", func(m *fsm.PartitionMetadata, d *topic.Definition) {
			m.Leader, m.LeaderEpoch, d.InstanceID = "new", 8, "replacement"
		}, false},
		{"new lifecycle", func(m *fsm.PartitionMetadata, d *topic.Definition) {
			m.Leader, m.LeaderEpoch, m.LifecycleEpoch, d.LifecycleEpoch = "new", 8, 4, 4
		}, false},
		{"contradictory same epoch", func(m *fsm.PartitionMetadata, _ *topic.Definition) { m.Leader = "new" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			retry := awaitPublishHandoff(ctx, command, before, "instance", func() (*fsm.PartitionMetadata, *topic.Definition) {
				calls++
				current := &fsm.PartitionMetadata{Leader: "old", LeaderEpoch: 7, LifecycleEpoch: 3, PartitionCount: 1}
				definition := &topic.Definition{InstanceID: "instance", LifecycleEpoch: 3}
				if calls > 1 {
					tc.change(current, definition)
				}
				return current, definition
			})
			require.Equal(t, tc.want, retry)
			require.Equal(t, 2, calls)
		})
	}
	oldState := func() (*fsm.PartitionMetadata, *topic.Definition) {
		return &fsm.PartitionMetadata{Leader: "old", LeaderEpoch: 7, LifecycleEpoch: 3, PartitionCount: 1}, &topic.Definition{InstanceID: "instance", LifecycleEpoch: 3}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.False(t, awaitPublishHandoff(ctx, command, before, "instance", oldState))
	deadline, stop := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer stop()
	require.False(t, awaitPublishHandoff(deadline, command, before, "instance", oldState))
}
