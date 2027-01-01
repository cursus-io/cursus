package observability

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	clustercontroller "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/observation"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/prometheus/client_golang/prometheus"
)

type topicSource interface {
	RuntimeSnapshot() topic.RuntimeSnapshot
}

type groupSource interface {
	ExportState() map[string]*coordinator.GroupStateSnapshot
}

type groupLifecycleSource interface {
	ObserveConsumerGroups() []coordinator.ConsumerGroupObservation
}

type diskSource interface {
	RuntimeSnapshot() disk.RuntimeSnapshot
}

type streamSource interface {
	ActiveCount() int
}

type clusterSource interface {
	RuntimeSnapshot() clustercontroller.RuntimeSnapshot
}

type transactionSource interface {
	RuntimeSnapshot() transaction.RuntimeSnapshot
}

// ReadinessSource reports whether the broker is ready to accept client work.
// Implementations must read memory only, without application/I/O lock waits.
type ReadinessSource interface {
	IsReady() bool
}

// Collector publishes expiring runtime observations. Collect never queries storage.
type Collector struct {
	worker        *observation.Worker[[]prometheus.Metric]
	storageWorker *observation.Worker[[]prometheus.Metric]
	topics        topicSource
	groups        groupSource
	disk          diskSource
	streams       streamSource
	cluster       clusterSource
	readiness     ReadinessSource
	descriptors   []*prometheus.Desc
	transactions  transactionSource

	observationMu       sync.Mutex
	observationFailures map[observationFailureKey]uint64

	ready                           *prometheus.Desc
	topicCount                      *prometheus.Desc
	metadataLoadFailure             *prometheus.Desc
	metadataRestoredTopics          *prometheus.Desc
	metadataOrphanTopics            *prometheus.Desc
	metadataDurabilityWarning       *prometheus.Desc
	metadataDurabilityWarningsTotal *prometheus.Desc
	partitionCount                  *prometheus.Desc
	logStart                        *prometheus.Desc
	logEnd                          *prometheus.Desc
	highWatermark                   *prometheus.Desc
	groupMembers                    *prometheus.Desc
	groupState                      *prometheus.Desc
	groupCoordinatorUp              *prometheus.Desc
	groupLastActivity               *prometheus.Desc
	groupLastRebalance              *prometheus.Desc
	groupObservationFailures        *prometheus.Desc
	groupGeneration                 *prometheus.Desc
	groupAssignments                *prometheus.Desc
	groupCommittedOffset            *prometheus.Desc
	groupLag                        *prometheus.Desc
	groupOffsetOutOfRange           *prometheus.Desc
	consumerMetadataIndexHit        *prometheus.Desc
	consumerMetadataIndexWork       *prometheus.Desc
	consumerMetadataRecovery        *prometheus.Desc
	consumerMetadataRestoredGroups  *prometheus.Desc
	consumerMetadataRestoredOffsets *prometheus.Desc
	consumerMetadataReplayedRecords *prometheus.Desc
	consumerMetadataOrphanRecords   *prometheus.Desc
	consumerMetadataCorruptRecords  *prometheus.Desc
	activeStreams                   *prometheus.Desc
	storageHandlers                 *prometheus.Desc
	storageSegments                 *prometheus.Desc
	storageBytes                    *prometheus.Desc
	storageFilesystemFreeBytes      *prometheus.Desc
	storageFilesystemTotalBytes     *prometheus.Desc
	storageFilesystemHeadroom       *prometheus.Desc
	storagePendingWrites            *prometheus.Desc
	storageActiveReaders            *prometheus.Desc
	storageStatFailures             *prometheus.Desc
	storageSegmentCacheEntries      *prometheus.Desc
	storageSegmentCacheHits         *prometheus.Desc
	storageSegmentCacheMisses       *prometheus.Desc
	storageSegmentCacheEvictions    *prometheus.Desc
	wireProtocolFailures            *prometheus.Desc
	wireDecompressionRejections     *prometheus.Desc
	distributionEnabled             *prometheus.Desc
	clusterBrokers                  *prometheus.Desc
	clusterHasLeader                *prometheus.Desc
	clusterIsLeader                 *prometheus.Desc
	clusterOffline                  *prometheus.Desc
	clusterUnderReplicated          *prometheus.Desc
	clusterAssignmentDeficient      *prometheus.Desc
	clusterInactivePartitions       *prometheus.Desc
	clusterInactiveReplicas         *prometheus.Desc
	clusterMinISRUnsatisfied        *prometheus.Desc
	topicMaterializationPending     *prometheus.Desc
	topicMaterializationAttempts    *prometheus.Desc
	topicMaterializationOldest      *prometheus.Desc
	partitionReplicas               *prometheus.Desc
	partitionExpectedReplicas       *prometheus.Desc
	partitionActiveReplicas         *prometheus.Desc
	partitionInSync                 *prometheus.Desc
	partitionMinInSyncReplicas      *prometheus.Desc
	partitionTopologyHealthy        *prometheus.Desc
	partitionLeaderEpoch            *prometheus.Desc
	partitionLeader                 *prometheus.Desc
	isrCatchupProofs                *prometheus.Desc
	transactionRecovery             *prometheus.Desc
	transactionStates               *prometheus.Desc
	transactionExpired              *prometheus.Desc
	transactionOldestActive         *prometheus.Desc
}

type observationFailureKey struct {
	topic  string
	group  string
	reason string
}

type observationGroupKey struct {
	topic string
	group string
}

type observationFailureSample struct {
	key   observationFailureKey
	value uint64
}

// NewCollector creates a broker runtime collector. Nil sources are supported.
func NewCollector(topics topicSource, groups groupSource, diskState diskSource, streams streamSource, cluster clusterSource, readiness ReadinessSource, transactions ...transactionSource) *Collector {
	c := &Collector{
		worker:                          observation.New[[]prometheus.Metric](5*time.Second, observation.Timeout, 15*time.Second),
		topics:                          topics,
		groups:                          groups,
		disk:                            diskState,
		streams:                         streams,
		cluster:                         cluster,
		readiness:                       readiness,
		ready:                           prometheus.NewDesc("cursus_broker_ready", "Whether the broker is ready to accept client work.", nil, nil),
		topicCount:                      prometheus.NewDesc("cursus_broker_topics", "Number of topics loaded by this broker.", nil, nil),
		metadataLoadFailure:             prometheus.NewDesc("cursus_topic_metadata_manifest_load_failure", "Whether the current durable topic manifest load failed.", nil, nil),
		metadataRestoredTopics:          prometheus.NewDesc("cursus_topic_metadata_restored_topics", "Topics restored from the durable standalone manifest during startup.", nil, nil),
		metadataOrphanTopics:            prometheus.NewDesc("cursus_topic_metadata_orphan_topics", "Persisted topic directories confirmed absent from the durable manifest.", nil, nil),
		metadataDurabilityWarning:       prometheus.NewDesc("cursus_topic_metadata_durability_warning", "Whether the latest committed topic metadata update has directory-sync durability uncertainty.", nil, nil),
		metadataDurabilityWarningsTotal: prometheus.NewDesc("cursus_topic_metadata_durability_warnings_total", "Topic metadata updates committed with directory-sync durability uncertainty.", nil, nil),
		partitionCount:                  prometheus.NewDesc("cursus_broker_partitions", "Number of topic partitions loaded by this broker.", nil, nil),
		logStart:                        prometheus.NewDesc("cursus_partition_log_start_offset", "Earliest retained offset for a partition.", []string{"topic", "partition"}, nil),
		logEnd:                          prometheus.NewDesc("cursus_partition_log_end_offset", "Next offset allocated in a partition.", []string{"topic", "partition"}, nil),
		highWatermark:                   prometheus.NewDesc("cursus_partition_high_watermark", "Next offset visible to committed readers.", []string{"topic", "partition"}, nil),
		groupMembers:                    prometheus.NewDesc("cursus_consumer_group_members", "Active members reported by the authoritative consumer group coordinator.", []string{"topic", "group"}, nil),
		groupState:                      prometheus.NewDesc("cursus_consumer_group_state", "Current authoritative consumer group state as a one-hot gauge.", []string{"topic", "group", "state"}, nil),
		groupCoordinatorUp:              prometheus.NewDesc("cursus_consumer_group_coordinator_up", "Whether this broker successfully resolved itself as the current group coordinator.", []string{"topic", "group"}, nil),
		groupLastActivity:               prometheus.NewDesc("cursus_consumer_group_last_activity_timestamp_seconds", "Unix timestamp of the last authoritative heartbeat or group lifecycle activity.", []string{"topic", "group"}, nil),
		groupLastRebalance:              prometheus.NewDesc("cursus_consumer_group_last_rebalance_timestamp_seconds", "Unix timestamp of the last authoritative completed group rebalance.", []string{"topic", "group"}, nil),
		groupObservationFailures:        prometheus.NewDesc("cursus_consumer_group_observation_failures_total", "Failed consumer group observation attempts by bounded reason.", []string{"topic", "group", "reason"}, nil),
		groupGeneration:                 prometheus.NewDesc("cursus_consumer_group_generation", "Current consumer group generation.", []string{"group", "topic"}, nil),
		groupAssignments:                prometheus.NewDesc("cursus_consumer_group_assigned_partitions", "Partitions assigned to active group members.", []string{"group", "topic"}, nil),
		groupCommittedOffset:            prometheus.NewDesc("cursus_consumer_group_committed_offset", "Known committed next offset on the authoritative group coordinator; omitted when the offset or partition observation is unavailable.", []string{"group", "topic", "partition"}, nil),
		groupLag:                        prometheus.NewDesc("cursus_consumer_group_lag", "Authoritative coordinator committed-reader lag, max(high watermark - committed next offset, 0); omitted when inputs are unavailable.", []string{"group", "topic", "partition"}, nil),
		groupOffsetOutOfRange:           prometheus.NewDesc("cursus_consumer_group_offset_out_of_range", "Whether the authoritative coordinator's known committed offset is outside its observed committed-readable range; omitted when inputs are unavailable.", []string{"group", "topic", "partition"}, nil),
		consumerMetadataIndexHit:        prometheus.NewDesc("cursus_consumer_metadata_index_hit", "Whether the last recovery used a validated current-state replay index.", nil, nil),
		consumerMetadataIndexWork:       prometheus.NewDesc("cursus_consumer_metadata_index_work", "Actual index and source work during the last recovery; source bytes count keys and payloads, not physical I/O.", []string{"unit"}, nil),
		consumerMetadataRecovery:        prometheus.NewDesc("cursus_consumer_metadata_recovery_ready", "Whether durable consumer metadata recovery completed without error.", []string{"phase"}, nil),
		consumerMetadataRestoredGroups:  prometheus.NewDesc("cursus_consumer_metadata_restored_groups", "Consumer groups restored during startup.", nil, nil),
		consumerMetadataRestoredOffsets: prometheus.NewDesc("cursus_consumer_metadata_restored_offsets", "Committed next-offset keys restored during startup.", nil, nil),
		consumerMetadataReplayedRecords: prometheus.NewDesc("cursus_consumer_metadata_replayed_records", "Internal metadata records scanned during startup.", nil, nil),
		consumerMetadataOrphanRecords:   prometheus.NewDesc("cursus_consumer_metadata_orphan_records", "Internal records fenced by a newer lifecycle or tombstone.", nil, nil),
		consumerMetadataCorruptRecords:  prometheus.NewDesc("cursus_consumer_metadata_corrupt_records", "Corrupt or inconsistent internal records found during startup.", nil, nil),
		activeStreams:                   prometheus.NewDesc("cursus_streams_active", "Currently registered streaming consumers.", nil, nil),
		storageHandlers:                 prometheus.NewDesc("cursus_storage_handlers", "Open partition storage handlers.", nil, nil),
		storageSegments:                 prometheus.NewDesc("cursus_storage_segments", "Open storage segments including active segments.", nil, nil),
		storageBytes:                    prometheus.NewDesc("cursus_storage_bytes", "Bytes used by segment and offset index files for open handlers.", nil, nil),
		storageFilesystemFreeBytes:      prometheus.NewDesc("cursus_storage_filesystem_free_bytes", "Filesystem bytes available to the broker log directory.", nil, nil),
		storageFilesystemTotalBytes:     prometheus.NewDesc("cursus_storage_filesystem_total_bytes", "Total filesystem bytes containing the broker log directory.", nil, nil),
		storageFilesystemHeadroom:       prometheus.NewDesc("cursus_storage_filesystem_headroom_ready", "Whether filesystem free space satisfies broker write admission thresholds.", nil, nil),
		storagePendingWrites:            prometheus.NewDesc("cursus_storage_pending_writes", "Messages waiting in storage write queues.", nil, nil),
		storageActiveReaders:            prometheus.NewDesc("cursus_storage_active_readers", "Readers currently accessing storage segments.", nil, nil),
		storageStatFailures:             prometheus.NewDesc("cursus_storage_stat_failures", "Storage files that could not be inspected during this scrape.", nil, nil),
		storageSegmentCacheEntries:      prometheus.NewDesc("cursus_storage_segment_cache_entries", "Open memory-mapped segment readers retained in the bounded cache.", nil, nil),
		storageSegmentCacheHits:         prometheus.NewDesc("cursus_storage_segment_cache_hits", "Segment reader cache hits for currently open handlers.", nil, nil),
		storageSegmentCacheMisses:       prometheus.NewDesc("cursus_storage_segment_cache_misses", "Segment reader cache misses for currently open handlers.", nil, nil),
		storageSegmentCacheEvictions:    prometheus.NewDesc("cursus_storage_segment_cache_evictions", "Segment reader cache evictions for currently open handlers.", nil, nil),
		wireProtocolFailures:            prometheus.NewDesc("cursus_wire_protocol_failures_total", "Wire v2 frames rejected by bounded protocol failure reason.", []string{"reason"}, nil),
		wireDecompressionRejections:     prometheus.NewDesc("cursus_wire_decompression_rejections_total", "Wire v2 payloads rejected by bounded decompression reason.", []string{"reason"}, nil),
		distributionEnabled:             prometheus.NewDesc("cursus_distribution_enabled", "Whether distributed cluster mode is enabled.", nil, nil),
		clusterBrokers:                  prometheus.NewDesc("cursus_cluster_brokers", "Brokers present in replicated cluster metadata.", nil, nil),
		clusterHasLeader:                prometheus.NewDesc("cursus_cluster_has_leader", "Whether this broker can resolve the cluster leader.", nil, nil),
		clusterIsLeader:                 prometheus.NewDesc("cursus_cluster_is_leader", "Whether this broker is the current cluster leader.", nil, nil),
		clusterOffline:                  prometheus.NewDesc("cursus_cluster_offline_partitions", "Partitions without an assigned leader.", nil, nil),
		clusterUnderReplicated:          prometheus.NewDesc("cursus_cluster_under_replicated_partitions", "Partitions whose active in-sync replica count is below the topic replication factor.", nil, nil),
		clusterAssignmentDeficient:      prometheus.NewDesc("cursus_cluster_assignment_deficient_partitions", "Partitions whose distinct assignment does not match the topic replication factor.", nil, nil),
		clusterInactivePartitions:       prometheus.NewDesc("cursus_cluster_inactive_replica_partitions", "Partitions assigned to at least one inactive or unknown broker.", nil, nil),
		clusterInactiveReplicas:         prometheus.NewDesc("cursus_cluster_inactive_replicas", "Replica assignments that reference inactive or unknown brokers.", nil, nil),
		clusterMinISRUnsatisfied:        prometheus.NewDesc("cursus_cluster_min_insync_unsatisfied_partitions", "Partitions whose active in-sync replica count is below effective min.insync.replicas.", nil, nil),
		topicMaterializationPending:     prometheus.NewDesc("cursus_cluster_topic_materializations_pending", "Node-local topic materialization operations waiting to converge.", []string{"operation"}, nil),
		topicMaterializationAttempts:    prometheus.NewDesc("cursus_cluster_topic_materialization_attempts_total", "Node-local topic materialization attempts by operation and result.", []string{"operation", "result"}, nil),
		topicMaterializationOldest:      prometheus.NewDesc("cursus_cluster_topic_materialization_oldest_pending_seconds", "Age of the oldest pending node-local topic materialization.", nil, nil),
		partitionReplicas:               prometheus.NewDesc("cursus_cluster_partition_replicas", "Configured replica count for a partition.", []string{"topic", "partition"}, nil),
		partitionExpectedReplicas:       prometheus.NewDesc("cursus_cluster_partition_expected_replicas", "Replica count declared by the durable topic definition.", []string{"topic", "partition"}, nil),
		partitionActiveReplicas:         prometheus.NewDesc("cursus_cluster_partition_active_replicas", "Assigned replicas backed by active brokers.", []string{"topic", "partition"}, nil),
		partitionInSync:                 prometheus.NewDesc("cursus_cluster_partition_in_sync_replicas", "In-sync replica count for a partition.", []string{"topic", "partition"}, nil),
		partitionMinInSyncReplicas:      prometheus.NewDesc("cursus_cluster_partition_min_insync_replicas", "Effective min.insync.replicas for a partition.", []string{"topic", "partition"}, nil),
		partitionTopologyHealthy:        prometheus.NewDesc("cursus_cluster_partition_topology_healthy", "Whether assignment, leader, and ISR satisfy the durable topic contract.", []string{"topic", "partition"}, nil),
		partitionLeaderEpoch:            prometheus.NewDesc("cursus_cluster_partition_leader_epoch", "Current partition leader epoch.", []string{"topic", "partition"}, nil),
		partitionLeader:                 prometheus.NewDesc("cursus_cluster_partition_leader", "Current partition leader identity.", []string{"topic", "partition", "broker_id"}, nil),
		isrCatchupProofs:                prometheus.NewDesc("cursus_cluster_isr_catchup_proofs_total", "ISR catch-up proofs by outcome and bounded reason.", []string{"outcome", "reason"}, nil),
		transactionRecovery:             prometheus.NewDesc("cursus_transaction_recovery_ready", "Whether transaction state recovery completed before serving.", nil, nil),
		transactionStates:               prometheus.NewDesc("cursus_transactions", "Transactions retained by coordinator state.", []string{"state"}, nil),
		transactionExpired:              prometheus.NewDesc("cursus_transactions_expired", "Expired transaction identities awaiting replacement or compaction.", nil, nil),
		transactionOldestActive:         prometheus.NewDesc("cursus_transaction_oldest_active_seconds", "Age of the oldest open or committing transaction.", nil, nil),
		observationFailures:             make(map[observationFailureKey]uint64),
	}
	if len(transactions) > 0 {
		c.transactions = transactions[0]
	}
	if diskState != nil {
		c.storageWorker = observation.New[[]prometheus.Metric](5*time.Second, observation.Timeout, 15*time.Second)
	}
	c.descriptors = []*prometheus.Desc{
		c.ready, c.topicCount, c.metadataLoadFailure, c.metadataRestoredTopics, c.metadataOrphanTopics,
		c.metadataDurabilityWarning, c.metadataDurabilityWarningsTotal,
		c.partitionCount, c.logStart, c.logEnd, c.highWatermark,
		c.groupMembers, c.groupState, c.groupCoordinatorUp, c.groupLastActivity,
		c.groupLastRebalance, c.groupObservationFailures,
		c.groupGeneration, c.groupAssignments, c.groupCommittedOffset,
		c.groupLag, c.groupOffsetOutOfRange,
		c.consumerMetadataIndexHit, c.consumerMetadataIndexWork, c.consumerMetadataRecovery, c.consumerMetadataRestoredGroups, c.consumerMetadataRestoredOffsets,
		c.consumerMetadataReplayedRecords, c.consumerMetadataOrphanRecords, c.consumerMetadataCorruptRecords,
		c.activeStreams, c.storageHandlers,
		c.storageSegments, c.storageBytes, c.storageFilesystemFreeBytes, c.storageFilesystemTotalBytes,
		c.storageFilesystemHeadroom, c.storagePendingWrites, c.storageActiveReaders,
		c.storageStatFailures, c.storageSegmentCacheEntries, c.storageSegmentCacheHits,
		c.storageSegmentCacheMisses, c.storageSegmentCacheEvictions,
		c.wireProtocolFailures, c.wireDecompressionRejections,
		c.distributionEnabled, c.clusterBrokers, c.clusterHasLeader,
		c.clusterIsLeader, c.clusterOffline, c.clusterUnderReplicated, c.clusterAssignmentDeficient,
		c.clusterInactivePartitions, c.clusterInactiveReplicas, c.clusterMinISRUnsatisfied,
		c.topicMaterializationPending,
		c.topicMaterializationAttempts, c.topicMaterializationOldest, c.partitionReplicas,
		c.partitionExpectedReplicas, c.partitionActiveReplicas, c.partitionInSync,
		c.partitionMinInSyncReplicas, c.partitionTopologyHealthy,
		c.partitionLeaderEpoch, c.partitionLeader, c.isrCatchupProofs,
		c.transactionRecovery, c.transactionStates, c.transactionExpired, c.transactionOldestActive,
	}
	c.descriptors = append(c.descriptors, observation.Descriptors...)
	return c
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, descriptor := range c.descriptors {
		ch <- descriptor
	}
}

func (c *Collector) sample(ctx context.Context) ([]prometheus.Metric, error) {
	var result []prometheus.Metric
	ch := func(m prometheus.Metric) { result = append(result, m) }
	topicState := topic.RuntimeSnapshot{}
	if c.topics != nil {
		topicState = c.topics.RuntimeSnapshot()
	}
	ch(gauge(c.topicCount, float64(topicState.TopicCount)))
	ch(gauge(c.metadataLoadFailure, boolValue(topicState.MetadataLoadFailure != "")))
	ch(gauge(c.metadataRestoredTopics, float64(topicState.MetadataRestoredTopicCount)))
	ch(gauge(c.metadataOrphanTopics, float64(topicState.MetadataOrphanTopicCount)))
	ch(gauge(c.metadataDurabilityWarning, boolValue(topicState.MetadataDurabilityWarning != "")))
	ch(prometheus.MustNewConstMetric(c.metadataDurabilityWarningsTotal, prometheus.CounterValue, float64(topicState.MetadataDurabilityWarningsTotal)))
	ch(gauge(c.partitionCount, float64(len(topicState.Partitions))))
	partitionState := make(map[string]topic.PartitionRuntimeSnapshot, len(topicState.Partitions))
	partitionKeysByTopic := make(map[string][]string, topicState.TopicCount)
	for _, partition := range topicState.Partitions {
		partitionLabel := strconv.Itoa(partition.Partition)
		key := partitionKey(partition.Topic, partition.Partition)
		partitionState[key] = partition
		partitionKeysByTopic[partition.Topic] = append(partitionKeysByTopic[partition.Topic], key)
		if partition.RangeUnavailable {
			continue
		}
		ch(gauge(c.logStart, float64(partition.LogStart), partition.Topic, partitionLabel))
		ch(gauge(c.logEnd, float64(partition.LogEnd), partition.Topic, partitionLabel))
		ch(gauge(c.highWatermark, float64(partition.HighWatermark), partition.Topic, partitionLabel))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	authoritative := c.collectGroupLifecycle(ch, partitionKeysByTopic)
	c.collectGroups(ch, partitionState, authoritative)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if recoverySource, ok := c.groups.(interface {
		RecoverySnapshot() coordinator.ConsumerMetadataRecoveryStatus
	}); ok {
		status := recoverySource.RecoverySnapshot()
		phase := status.Phase
		if phase == "" {
			phase = "unknown"
		}
		ch(gauge(c.consumerMetadataRecovery, boolValue(status.Ready && status.Failure == ""), phase))
		ch(gauge(c.consumerMetadataIndexHit, boolValue(status.IndexHit)))
		for unit, value := range map[string]int{"transaction_checks": status.IndexTransactionChecks, "read_bytes": status.IndexReadBytes, "write_bytes": status.IndexWriteBytes, "source_records": status.IndexSourceRecords, "source_payload_bytes": status.IndexSourcePayloadBytes} {
			ch(gauge(c.consumerMetadataIndexWork, float64(value), unit))
		}
		ch(gauge(c.consumerMetadataRestoredGroups, float64(status.RestoredGroups)))
		ch(gauge(c.consumerMetadataRestoredOffsets, float64(status.RestoredOffsets)))
		ch(gauge(c.consumerMetadataReplayedRecords, float64(status.ReplayedRecords)))
		ch(gauge(c.consumerMetadataOrphanRecords, float64(status.OrphanRecords)))
		ch(gauge(c.consumerMetadataCorruptRecords, float64(status.CorruptRecords)))
	}

	activeStreams := 0
	if c.streams != nil {
		activeStreams = c.streams.ActiveCount()
	}
	ch(gauge(c.activeStreams, float64(activeStreams)))
	c.collectWire(ch)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.collectCluster(ch)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.collectTransactions(ch)
	return result, ctx.Err()
}

func (c *Collector) collectTransactions(ch func(prometheus.Metric)) {
	state := transaction.RuntimeSnapshot{}
	if c.transactions != nil {
		state = c.transactions.RuntimeSnapshot()
	}
	ch(gauge(c.transactionRecovery, boolValue(state.RecoveryReady)))
	for _, transactionState := range []transaction.State{transaction.StateOpen, transaction.StateCommitting, transaction.StateCommitted, transaction.StateAborted} {
		ch(gauge(c.transactionStates, float64(state.ByState[transactionState]), string(transactionState)))
	}
	ch(gauge(c.transactionExpired, float64(state.Expired)))
	ch(gauge(c.transactionOldestActive, state.OldestActiveAgeSeconds))
}
func (c *Collector) collectGroups(
	ch func(prometheus.Metric),
	partitions map[string]topic.PartitionRuntimeSnapshot,
	authoritative map[observationGroupKey]struct{},
) {
	if c.groups == nil || len(authoritative) == 0 {
		return
	}
	groups := c.groups.ExportState()
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		state := groups[name]
		if state == nil || state.Deleted {
			continue
		}
		if _, ok := authoritative[observationGroupKey{topic: state.TopicName, group: name}]; !ok {
			continue
		}
		assignments := 0
		for _, memberAssignments := range state.Members {
			assignments += len(memberAssignments)
		}
		ch(gauge(c.groupGeneration, float64(state.Generation), name, state.TopicName))
		ch(gauge(c.groupAssignments, float64(assignments), name, state.TopicName))

		positions := make(map[string]uint64)
		// Missing commits are unknown, not a durable commit at offset zero.
		for topicName, offsets := range state.Offsets {
			for partition, offset := range offsets {
				positions[partitionKey(topicName, partition)] = offset
			}
		}

		keys := make([]string, 0, len(positions))
		for key := range positions {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			partition, exists := partitions[key]
			if !exists {
				continue
			}
			committed := positions[key]
			partitionLabel := strconv.Itoa(partition.Partition)
			ch(gauge(c.groupCommittedOffset, float64(committed), name, partition.Topic, partitionLabel))
			if partition.RangeUnavailable {
				continue
			}
			lag := uint64(0)
			if partition.HighWatermark > committed {
				lag = partition.HighWatermark - committed
			}
			outOfRange := committed < partition.LogStart || committed > partition.HighWatermark
			ch(gauge(c.groupLag, float64(lag), name, partition.Topic, partitionLabel))
			ch(gauge(c.groupOffsetOutOfRange, boolValue(outOfRange), name, partition.Topic, partitionLabel))
		}
	}
}

func (c *Collector) collectGroupLifecycle(ch func(prometheus.Metric), partitionKeysByTopic map[string][]string) map[observationGroupKey]struct{} {
	authoritative := make(map[observationGroupKey]struct{})
	if c.groups == nil {
		return authoritative
	}

	observations := c.consumerGroupObservations()
	failed := make([]observationFailureKey, 0)
	active := make(map[observationGroupKey]struct{}, len(observations))
	for _, observation := range observations {
		active[observationGroupKey{topic: observation.TopicName, group: observation.GroupName}] = struct{}{}

		failureReason := boundedObservationFailureReason(observation.ObservationError)
		if failureReason == "" && !topicObserved(observation.TopicName, partitionKeysByTopic) {
			failureReason = coordinator.ObservationFailureTopicLookup
		}
		if failureReason != "" {
			failed = append(failed, observationFailureKey{
				topic: observation.TopicName, group: observation.GroupName, reason: failureReason,
			})
		}

		ch(gauge(c.groupCoordinatorUp, boolValue(observation.CoordinatorUp), observation.TopicName, observation.GroupName))
		if !observation.CoordinatorUp || failureReason != "" {
			continue
		}
		authoritative[observationGroupKey{topic: observation.TopicName, group: observation.GroupName}] = struct{}{}

		ch(gauge(c.groupMembers, float64(observation.MemberCount), observation.TopicName, observation.GroupName))
		for _, state := range []string{coordinator.ConsumerGroupStateStable, coordinator.ConsumerGroupStateEmpty} {
			ch(gauge(c.groupState, boolValue(observation.State == state), observation.TopicName, observation.GroupName, state))
		}
		ch(gauge(c.groupLastActivity, timestampSeconds(observation.LastActivity), observation.TopicName, observation.GroupName))
		ch(gauge(c.groupLastRebalance, timestampSeconds(observation.LastRebalance), observation.TopicName, observation.GroupName))
	}
	c.collectObservationFailureCounters(ch, active, failed)
	return authoritative
}

func (c *Collector) consumerGroupObservations() []coordinator.ConsumerGroupObservation {
	if source, ok := c.groups.(groupLifecycleSource); ok {
		return source.ObserveConsumerGroups()
	}

	groups := c.groups.ExportState()
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	sort.Strings(names)
	observations := make([]coordinator.ConsumerGroupObservation, 0, len(names))
	for _, name := range names {
		state := groups[name]
		if state == nil || state.Deleted {
			continue
		}
		groupState := coordinator.ConsumerGroupStateStable
		if len(state.Members) == 0 {
			groupState = coordinator.ConsumerGroupStateEmpty
		}
		observations = append(observations, coordinator.ConsumerGroupObservation{
			TopicName:     state.TopicName,
			GroupName:     name,
			MemberCount:   len(state.Members),
			State:         groupState,
			LastActivity:  state.LastActivity,
			LastRebalance: state.LastRebalance,
			// ExportState alone cannot establish ownership, even if the local
			// snapshot is populated. The production coordinator supplies the
			// explicit standalone/distributed observation contract above.
			ObservationError: coordinator.ObservationFailureCoordinatorLookup,
		})
	}
	return observations
}

func (c *Collector) collectObservationFailureCounters(
	ch func(prometheus.Metric),
	active map[observationGroupKey]struct{},
	failed []observationFailureKey,
) {
	c.observationMu.Lock()
	for key := range c.observationFailures {
		if _, ok := active[observationGroupKey{topic: key.topic, group: key.group}]; !ok {
			delete(c.observationFailures, key)
		}
	}
	for _, key := range failed {
		if _, ok := active[observationGroupKey{topic: key.topic, group: key.group}]; ok {
			c.observationFailures[key]++
		}
	}
	samples := make([]observationFailureSample, 0, len(c.observationFailures))
	for key, value := range c.observationFailures {
		samples = append(samples, observationFailureSample{key: key, value: value})
	}
	c.observationMu.Unlock()

	sort.Slice(samples, func(i, j int) bool {
		if samples[i].key.topic != samples[j].key.topic {
			return samples[i].key.topic < samples[j].key.topic
		}
		if samples[i].key.group != samples[j].key.group {
			return samples[i].key.group < samples[j].key.group
		}
		return samples[i].key.reason < samples[j].key.reason
	})

	for _, sample := range samples {
		key := sample.key
		ch(counter(c.groupObservationFailures, float64(sample.value), key.topic, key.group, key.reason))
	}
}

func topicObserved(topicName string, partitionKeysByTopic map[string][]string) bool {
	if topicName == "" || strings.ContainsAny(topicName, "*?") {
		return true
	}
	_, ok := partitionKeysByTopic[topicName]
	return ok
}

func boundedObservationFailureReason(reason string) string {
	switch reason {
	case "":
		return ""
	case coordinator.ObservationFailureCoordinatorLookup,
		coordinator.ObservationFailureGroupLookup,
		coordinator.ObservationFailureTopicLookup:
		return reason
	default:
		return coordinator.ObservationFailureCoordinatorLookup
	}
}

func timestampSeconds(value time.Time) float64 {
	if value.IsZero() {
		return 0
	}
	return float64(value.Unix())
}

func (c *Collector) sampleStorage(ctx context.Context) ([]prometheus.Metric, error) {
	state := c.disk.RuntimeSnapshot()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if state.StatFailures > 0 {
		return nil, fmt.Errorf("storage observation failed: %d file measurement failures", state.StatFailures)
	}
	return []prometheus.Metric{
		gauge(c.storageHandlers, float64(state.Handlers)),
		gauge(c.storageSegments, float64(state.Segments)),
		gauge(c.storageBytes, float64(state.Bytes)),
		gauge(c.storageFilesystemFreeBytes, float64(state.FilesystemFreeBytes)),
		gauge(c.storageFilesystemTotalBytes, float64(state.FilesystemTotalBytes)),
		gauge(c.storageFilesystemHeadroom, boolValue(state.FilesystemHeadroomOK)),
		gauge(c.storagePendingWrites, float64(state.PendingWrites)),
		gauge(c.storageActiveReaders, float64(state.ActiveReaders)),
		gauge(c.storageStatFailures, float64(state.StatFailures)),
		gauge(c.storageSegmentCacheEntries, float64(state.SegmentCacheEntries)),
		gauge(c.storageSegmentCacheHits, float64(state.SegmentCacheHits)),
		gauge(c.storageSegmentCacheMisses, float64(state.SegmentCacheMisses)),
		gauge(c.storageSegmentCacheEvictions, float64(state.SegmentCacheEvictions)),
	}, nil
}

func (c *Collector) collectWire(ch func(prometheus.Metric)) {
	state := wire.RuntimeMetrics()
	for _, reason := range sortedCounterKeys(state.ProtocolFailures) {
		ch(counter(c.wireProtocolFailures, float64(state.ProtocolFailures[reason]), reason))
	}
	for _, reason := range sortedCounterKeys(state.DecompressionRejections) {
		ch(counter(c.wireDecompressionRejections, float64(state.DecompressionRejections[reason]), reason))
	}
}

func (c *Collector) collectCluster(ch func(prometheus.Metric)) {
	state := clustercontroller.RuntimeSnapshot{}
	if c.cluster != nil {
		state = c.cluster.RuntimeSnapshot()
	}
	ch(gauge(c.distributionEnabled, boolValue(state.Enabled)))
	ch(gauge(c.clusterBrokers, float64(state.BrokerCount)))
	ch(gauge(c.clusterHasLeader, boolValue(state.HasLeader)))
	ch(gauge(c.clusterIsLeader, boolValue(state.IsLeader)))
	ch(gauge(c.clusterOffline, float64(state.Offline)))
	ch(gauge(c.clusterUnderReplicated, float64(state.UnderReplicated)))
	ch(gauge(c.clusterAssignmentDeficient, float64(state.AssignmentDeficient)))
	ch(gauge(c.clusterInactivePartitions, float64(state.InactiveReplicaPartitions)))
	ch(gauge(c.clusterInactiveReplicas, float64(state.InactiveReplicas)))
	ch(gauge(c.clusterMinISRUnsatisfied, float64(state.MinISRUnsatisfied)))
	for _, metric := range replication.ISRProofMetrics() {
		ch(counter(c.isrCatchupProofs, float64(metric.Count), metric.Outcome, metric.Reason))
	}
	for _, operation := range []string{"create", "restore", "delete"} {
		ch(gauge(c.topicMaterializationPending, float64(state.TopicMaterializationsPending[operation]), operation))
		attempts := state.TopicMaterializationAttempts[operation]
		ch(counter(c.topicMaterializationAttempts, float64(attempts.Success), operation, "success"))
		ch(counter(c.topicMaterializationAttempts, float64(attempts.Failure), operation, "failure"))
	}
	ch(gauge(c.topicMaterializationOldest, state.TopicMaterializationOldestPending))
	for _, partition := range state.PartitionDetails {
		partitionLabel := strconv.Itoa(partition.Partition)
		ch(gauge(c.partitionReplicas, float64(partition.Replicas), partition.Topic, partitionLabel))
		ch(gauge(c.partitionExpectedReplicas, float64(partition.ExpectedReplicas), partition.Topic, partitionLabel))
		ch(gauge(c.partitionActiveReplicas, float64(partition.ActiveReplicas), partition.Topic, partitionLabel))
		ch(gauge(c.partitionInSync, float64(partition.InSync), partition.Topic, partitionLabel))
		ch(gauge(c.partitionMinInSyncReplicas, float64(partition.MinInSyncReplicas), partition.Topic, partitionLabel))
		ch(gauge(c.partitionTopologyHealthy, boolValue(partition.Healthy), partition.Topic, partitionLabel))
		ch(gauge(c.partitionLeaderEpoch, float64(partition.LeaderEpoch), partition.Topic, partitionLabel))
		if partition.Leader != "" {
			ch(gauge(c.partitionLeader, 1, partition.Topic, partitionLabel, partition.Leader))
		}
	}
}

func sortedCounterKeys(counters map[string]uint64) []string {
	keys := make([]string, 0, len(counters))
	for key := range counters {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func partitionKey(topicName string, partition int) string {
	return fmt.Sprintf("%s\x00%d", topicName, partition)
}

func boolValue(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func counter(desc *prometheus.Desc, value float64, labels ...string) prometheus.Metric {
	return prometheus.MustNewConstMetric(desc, prometheus.CounterValue, value, labels...)
}

func gauge(desc *prometheus.Desc, value float64, labels ...string) prometheus.Metric {
	return prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...)
}
