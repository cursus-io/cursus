package controller

import (
	"fmt"
	"testing"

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
			require.Equal(t, tc.want, retryablePublishHandoff(command, before, "instance", &current, &definition))
		})
	}
}

func TestPartitionPreparationErrorReportsOnlyPreAppendRecoveryAsRetryable(t *testing.T) {
	ch, _ := newTestHandler(t)
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("%w: moved", clusterController.ErrPartitionLeaderFenced)), "NOT_PARTITION_LEADER outcome=not_accepted")
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("%w: loading", errPartitionPreparationPending)), "partition_recovery_pending outcome=not_accepted")
	require.Contains(t, ch.partitionPreparationErrorResponse(fmt.Errorf("stale topic lifecycle epoch")), "broker_error")
}
