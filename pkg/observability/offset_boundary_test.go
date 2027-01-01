package observability

import (
	"errors"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestOffsetBoundaryLagAndRecovery(t *testing.T) {
	replica := func() (*topic.TopicManager, *topic.Partition) {
		cfg := config.DefaultConfig()
		cfg.LogDir, cfg.IndexSize = t.TempDir(), 1024
		cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
		dm := disk.NewDiskManager(cfg)
		t.Cleanup(dm.CloseAllHandlers)
		tm := topic.NewTopicManager(cfg, dm, nil)
		t.Cleanup(tm.Stop)
		require.NoError(t, tm.CreateTopic("events", 1, false, false))
		return tm, tm.GetTopic("events").Partitions[0]
	}
	_, leader := replica()
	local, follower := replica()
	require.NoError(t, leader.EnqueueBatchSync([]types.Message{{Payload: "delivered"}}))
	end := leader.GetHWM()
	require.Equal(t, uint64(1), end)
	groups := fixedGroups{snapshot: map[string]*coordinator.GroupStateSnapshot{"idle": {
		TopicName: "events", Offsets: map[string]map[int]uint64{"events": {0: end}},
	}}}
	collector := newSampleCollector(local, groups, fixedDisk{}, nil, nil, fixedReadiness(true))
	labels := map[string]string{"topic": "events", "group": "idle", "partition": "0"}
	// Group ownership does not require leadership of the input partition.
	require.Error(t, follower.ApplyReplicaHWM(end))
	require.Zero(t, follower.GetHWM())
	lagging := gatherOffsetMetrics(t, collector)
	assertGauge(t, lagging, offsetMetricNames[2], labels, 1)
	records, err := leader.ReadCommitted(0, 1)
	require.NoError(t, err)
	require.Len(t, records, 1)
	require.Equal(t, "delivered", records[0].Payload)
	require.NoError(t, follower.ReplicaAppend(records))
	require.NoError(t, follower.ApplyReplicaHWM(end))
	require.NoError(t, follower.ReconcileCommittedHWM(end))
	assertGauge(t, gatherOffsetMetrics(t, collector), offsetMetricNames[2], labels, 0)

	follower.MarkReconciliationPending(errors.New("repair"))
	fenced := gatherOffsetMetrics(t, collector)
	assertGauge(t, fenced, offsetMetricNames[0], labels, 1)
	assertMetricMissing(t, fenced, offsetMetricNames[1], labels)
	assertMetricMissing(t, fenced, offsetMetricNames[2], labels)
	assertMetricMissing(t, fenced, "cursus_partition_high_watermark", map[string]string{"topic": "events", "partition": "0"})
	require.NoError(t, follower.CompleteReconciliation(follower.ReconciliationError(), end))
	recovered := gatherOffsetMetrics(t, collector)
	assertGauge(t, recovered, offsetMetricNames[2], labels, 0)
	assertGauge(t, recovered, offsetMetricNames[1], labels, 0)
}
