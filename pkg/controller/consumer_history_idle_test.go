package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/hashicorp/raft"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func idleConsumerHistoryFixture(t *testing.T, groups int) (*CommandHandler, *fsm.BrokerFSM, *topic.Partition) {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution, cfg.ConsumerRecoveryIndexEnabled, cfg.ConsumerHistoryCompactionEnabled = true, true, true
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreePercent, cfg.SegmentSize = 0, 64<<10
	cfg.ConsumerHistoryScanRecordsPerSecond, cfg.ConsumerHistoryScanBytesPerSecond = 1<<30, 1<<30
	dm := disk.NewDiskManager(cfg)
	t.Cleanup(dm.CloseAllHandlers)
	tm := topic.NewTopicManager(cfg, dm, nil)
	t.Cleanup(tm.Stop)
	c, err := coordinator.NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, tm)
	require.NoError(t, err)
	t.Cleanup(c.Stop)
	state := fsm.NewBrokerFSM(tm, c)
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(fmt.Sprintf(`REGISTER:{"id":"local","addr":"127.0.0.1:7000","status":"active","incarnation_id":"local-process","lifecycle_protocol":%d,"recovery_protocol":2}`, fsm.ConsumerTransactionHistoryProtocolVersion))}))
	definition := topic.DefaultDefinition(config.ConsumerOffsetsTopicName, cfg)
	definition.Partitions, definition.ReplicationFactor = 4, 1
	definition.Policy = topic.ConsumerMetadataPolicy()
	payload, err := json.Marshal(fsm.TopicCommand{Definition: &definition, LeaderID: "local"})
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Index: 2, Data: append([]byte("TOPIC:"), payload...)}))
	h := newCoordinatorRoutingHandler("local", state, c)
	h.TopicManager, h.Config = tm, cfg
	h.Cluster = clusterController.NewClusterController(context.Background(), cfg, h.Cluster.RaftManager, nil, "local", "127.0.0.1:7000")
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	manager := transaction.NewManager()
	state.SetTransactionManager(manager)
	h.TxnManager = manager
	tm.SetTransactionDecisionResolver(manager)
	for _, p := range tm.GetTopic(config.ConsumerOffsetsTopicName).Partitions {
		p.SetHWM(0)
	}
	p, err := tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(0)
	require.NoError(t, err)
	var next uint64
	for i := 0; i < groups; i++ {
		group := fmt.Sprintf("idle-%06d", i)
		registration := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordRegistration, Group: group, Topic: "orders", Epoch: 1, PartitionCount: 64, Timestamp: time.Unix(1, 0)}
		offsets := make([]coordinator.OffsetItem, 64)
		for j := range offsets {
			offsets[j] = coordinator.OffsetItem{Partition: j, Offset: 42}
		}
		snapshot := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordOffsetSnapshot, Group: group, Topic: "orders", Epoch: 1, Revision: 1, Offsets: offsets}
		require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, registration, next), consumerMetadataMessage(t, snapshot, next+1)}))
		next += 2
	}
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(next))
	metadata := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	metadata.CommittedHWM = next
	applyProjectionMetadata(t, state, 0, metadata)
	require.NoError(t, h.RecoverDistributedConsumerMetadata(context.Background()))
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`CONSUMER_ROUTING_ACTIVATE:{"voters":["local"]}`)}))
	require.Nil(t, state.Apply(&raft.Log{Data: []byte(`CONSUMER_HISTORY_ACTIVATE:{"voters":["local"]}`)}))
	require.NoError(t, h.refreshLocalGroupRecovery())
	return h, state, p
}

func idleHistoryReadBytes(t *testing.T) float64 {
	t.Helper()
	var metric dto.Metric
	require.NoError(t, metrics.ConsumerHistoryReadPayloadBytes.Write(&metric))
	return metric.GetCounter().GetValue()
}

func TestConsumerHistoryCompactionBackoffOnExpensiveNoProgress(t *testing.T) {
	interval := time.Second
	delay := interval
	noRemoval := disk.CompactionResult{SkippedReason: "no_superseded_records"}
	for _, seconds := range []int{2, 4, 8, 16, 30, 30} {
		delay = nextConsumerHistoryDelay(interval, delay, noRemoval, nil)
		require.Equal(t, time.Duration(seconds)*time.Second, delay)
	}
	require.Equal(t, interval, nextConsumerHistoryDelay(interval, delay, disk.CompactionResult{SkippedReason: "unchanged_history"}, nil))
	require.Equal(t, interval, nextConsumerHistoryDelay(interval, delay, disk.CompactionResult{RecordsRemoved: 1}, nil))
	require.Equal(t, interval, nextConsumerHistoryDelay(interval, delay, disk.CompactionResult{SegmentsRewritten: 1}, fmt.Errorf("later segment deferred")))
	require.Equal(t, 2*time.Second, nextConsumerHistoryDelay(interval, interval, disk.CompactionResult{}, fmt.Errorf("authority changed")))
	require.Equal(t, 5*time.Minute, nextConsumerHistoryDelay(5*time.Minute, 5*time.Minute, noRemoval, nil))
}

func TestConsumerHistoryIdleCacheInvalidatesAndReclaims(t *testing.T) {
	h, state, p := idleConsumerHistoryFixture(t, 64)
	ctx := context.Background()
	cursor := consumerHistoryCursor{}
	expectScan := func() {
		t.Helper()
		before := idleHistoryReadBytes(t)
		result, err := h.compactConsumerHistory(ctx, &cursor)
		require.NoError(t, err)
		require.Zero(t, result.RecordsRemoved)
		require.Equal(t, "no_superseded_records", result.SkippedReason)
		require.Greater(t, idleHistoryReadBytes(t), before)
	}
	expectIdle := func() {
		t.Helper()
		before := idleHistoryReadBytes(t)
		result, err := h.compactConsumerHistory(ctx, &cursor)
		require.NoError(t, err)
		require.Equal(t, "unchanged_history", result.SkippedReason)
		require.Equal(t, before, idleHistoryReadBytes(t))
	}
	expectScan()
	expectIdle()
	// Transaction decisions and resolver binding can change at the same HWM.
	_, _, err := h.TxnManager.InitProducerWithMode("idle-transaction", transaction.ModeProcessingV1)
	require.NoError(t, err)
	expectScan()
	expectIdle()
	p.SetTransactionDecisionResolver(h.TxnManager)
	expectScan()
	expectIdle()
	// A compatibility baseline change does not require a new log record.
	require.NoError(t, h.Coordinator.RegisterGroupFromFSM("orders", "historical", 1))
	expectScan()
	expectIdle()
	// A restarted monitor has no certification cache.
	cursor = consumerHistoryCursor{}
	expectScan()
	expectIdle()

	// A new committed record supersedes a snapshot in a closed segment.
	next := p.NextOffset()
	offsets := make([]coordinator.OffsetItem, 64)
	for j := range offsets {
		offsets[j] = coordinator.OffsetItem{Partition: j, Offset: 42}
	}
	offsets[0].Offset = 43
	record := coordinator.ConsumerMetadataRecord{
		Version: 1, Type: coordinator.ConsumerMetadataRecordOffsetSnapshot,
		Group: "idle-000000", Topic: "orders", Epoch: 1, Revision: 2,
		Offsets: offsets,
	}
	require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, record, next)}))
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(next+1))
	metadata := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-0")
	metadata.CommittedHWM = next + 1
	applyProjectionMetadata(t, state, 0, metadata)
	before := idleHistoryReadBytes(t)
	var removed int
	for i := 0; i < 3 && removed == 0; i++ {
		result, err := h.compactConsumerHistory(ctx, &cursor)
		require.NoError(t, err)
		removed += result.RecordsRemoved
	}
	require.Positive(t, removed)
	require.Greater(t, idleHistoryReadBytes(t), before)
	require.NoError(t, os.Remove(h.Config.LogDir+"/.consumer-replay-index.json"))
	require.NoError(t, h.recoverDistributedConsumerMetadata(ctx, true))
	recovery := h.Coordinator.RecoverySnapshot()
	require.False(t, recovery.IndexHit)
	require.Positive(t, recovery.IndexSourceRecords)
	require.Positive(t, recovery.IndexSourcePayloadBytes)
	t.Logf("cache-absent recovery source_records=%d source_payload_bytes=%d", recovery.IndexSourceRecords, recovery.IndexSourcePayloadBytes)
	offset, ok := h.Coordinator.GetOffset("idle-000000", "orders", 0)
	require.True(t, ok)
	require.Equal(t, uint64(43), offset)
}

func TestConsumerHistoryIdleCacheBindsAllSourcesAndRanges(t *testing.T) {
	makeSnapshot := func() *consumerHistoryIdleSnapshot {
		return &consumerHistoryIdleSnapshot{
			metadata: []fsm.PartitionMetadata{{CommittedHWM: 40}, {CommittedHWM: 80}},
			sources: []consumerHistoryIdleSource{
				{identity: "prefix-0", first: 0, end: 40},
				{identity: "prefix-1", first: 0, end: 80},
			},
		}
	}
	var cache consumerHistoryIdleCache
	cache.resetFor(makeSnapshot())
	cache.remember(0, 0, 10)
	cache.remember(0, 20, 30)
	require.False(t, cache.contains(0, 0, 30), "uncertified gap must not be skipped")
	cache.remember(0, 10, 20)
	require.True(t, cache.contains(0, 0, 30))
	require.False(t, cache.contains(1, 0, 30))
	cache.resetFor(makeSnapshot())
	require.True(t, cache.contains(0, 0, 30))
	appended := makeSnapshot()
	appended.metadata[1].CommittedHWM++
	appended.sources[1].end++
	cache.remember(1, 0, 10)
	cache.resetFor(appended)
	require.True(t, cache.contains(0, 0, 30), "unrelated append does not supersede a target record")
	require.False(t, cache.contains(1, 0, 10), "the appended source needs a new proof")
	for name, change := range map[string]func(*consumerHistoryIdleSnapshot){
		"other partition HWM":    func(s *consumerHistoryIdleSnapshot) { s.metadata[1].CommittedHWM++ },
		"other prefix rewrite":   func(s *consumerHistoryIdleSnapshot) { s.sources[1].identity = "replaced" },
		"retention":              func(s *consumerHistoryIdleSnapshot) { s.sources[1].first++ },
		"transaction activation": func(s *consumerHistoryIdleSnapshot) { s.transactionHistory = true },
		"topology change":        func(s *consumerHistoryIdleSnapshot) { s.metadata[1].LeaderEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			cache.resetFor(makeSnapshot())
			cache.remember(0, 0, 30)
			changed := makeSnapshot()
			change(changed)
			cache.resetFor(changed)
			require.False(t, cache.contains(0, 0, 30))
		})
	}
	cache.resetFor(makeSnapshot())
	cache.remember(0, 0, 30)
	cache.resetFor(nil)
	require.False(t, cache.contains(0, 0, 30), "unavailable provenance must never skip")
}

// Opt-in real-disk fixture. The same test can be run on the baseline revision.
// Heap peak is sampled, all allocation bytes are cumulative, and scan bytes are
// decoded key/payload bytes rather than physical device reads.
func TestConsumerHistoryIdleMeasurement(t *testing.T) {
	if os.Getenv("RUN_CONSUMER_HISTORY_IDLE_MEASURE") != "1" {
		t.Skip("set RUN_CONSUMER_HISTORY_IDLE_MEASURE=1")
	}
	h, _, _ := idleConsumerHistoryFixture(t, 1024)
	cursor := consumerHistoryCursor{}
	result, err := h.compactConsumerHistory(context.Background(), &cursor)
	require.NoError(t, err)
	require.Zero(t, result.RecordsRemoved)
	runtime.GC()
	var start, finish runtime.MemStats
	runtime.ReadMemStats(&start)
	before := idleHistoryReadBytes(t)
	stop, peakResult := make(chan struct{}), make(chan uint64, 1)
	defer func() {
		if stop != nil {
			close(stop)
			<-peakResult
		}
	}()
	go func() {
		peak := start.HeapAlloc
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				peakResult <- peak
				return
			case <-ticker.C:
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				peak = max(peak, stats.HeapAlloc)
			}
		}
	}()
	started := time.Now()
	for i := 0; i < 5; i++ {
		result, err := h.compactConsumerHistory(context.Background(), &cursor)
		require.NoError(t, err)
		require.Zero(t, result.RecordsRemoved)
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&finish)
	close(stop)
	peak := max(<-peakResult, finish.HeapAlloc)
	stop = nil
	t.Logf("idle_measurement passes=5 source_payload_bytes=%.0f allocation_bytes=%d start_heap_bytes=%d peak_heap_bytes=%d end_heap_bytes=%d elapsed=%s", idleHistoryReadBytes(t)-before, finish.TotalAlloc-start.TotalAlloc, start.HeapAlloc, peak, finish.HeapAlloc, elapsed)
}

// A new record in an unrelated source must not trigger a complete certification
// of a previously clean partition. A target append still requires certification
// and the existing test exercises actual reclamation and restart replay.
func TestConsumerHistoryIdleCacheSkipsUnrelatedAppend(t *testing.T) {
	h, state, _ := idleConsumerHistoryFixture(t, 64)
	ctx := context.Background()
	cursor := consumerHistoryCursor{}
	result, err := h.compactConsumerHistory(ctx, &cursor)
	require.NoError(t, err)
	require.Equal(t, "no_superseded_records", result.SkippedReason)
	p, err := h.TopicManager.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(1)
	require.NoError(t, err)
	record := coordinator.ConsumerMetadataRecord{Version: 1, Type: coordinator.ConsumerMetadataRecordRegistration,
		Group: "unrelated-append", Topic: "orders", Epoch: 1, PartitionCount: 1}
	require.NoError(t, p.ReplicaAppend([]types.Message{consumerMetadataMessage(t, record, 0)}))
	p.FlushDisk()
	require.NoError(t, p.ApplyReplicaHWM(1))
	metadata := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-1")
	metadata.CommittedHWM = 1
	applyProjectionMetadata(t, state, 1, metadata)
	before := idleHistoryReadBytes(t)
	result, err = h.compactConsumerHistory(ctx, &cursor)
	require.NoError(t, err)
	require.Equal(t, "unchanged_history", result.SkippedReason)
	require.Equal(t, before, idleHistoryReadBytes(t))
}

func TestConsumerHistoryDefersWhileOwnershipRecoveryIsPending(t *testing.T) {
	h, _, _ := idleConsumerHistoryFixture(t, 64)
	h.groupRecoveryMu.Lock()
	delete(h.groupRecoveryOwnership, 0)
	h.groupRecoveryMu.Unlock()
	before := idleHistoryReadBytes(t)
	result, err := h.compactConsumerHistory(context.Background(), &consumerHistoryCursor{})
	require.NoError(t, err)
	require.Equal(t, "ownership_recovery_pending", result.SkippedReason)
	require.Equal(t, before, idleHistoryReadBytes(t))
	require.NoError(t, h.refreshLocalGroupRecovery())
	result, err = h.compactConsumerHistory(context.Background(), &consumerHistoryCursor{})
	require.NoError(t, err)
	require.Equal(t, "no_superseded_records", result.SkippedReason)
}
