package fsm

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

// Equal original consumer histories can have different physical digests after
// independently certified compaction. This reproduces the quorum split.
func TestEmptyISRConsumerHistoryDifferentRetainedPrefixes(t *testing.T) {
	f, proofs := consumerEmptyISRQuorumFixture(t)
	command, ready, err := f.BuildISREmptyRecoveryCommand(proofs)
	require.NoError(t, err)
	require.True(t, ready, "equal original histories with different physical compaction must not split a certified quorum")
	require.Nil(t, applyEmptyISRRecovery(t, f, command))
	require.Equal(t, []string{"node-1", "node-2"}, f.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-0").ISR)
}

func consumerEmptyISRQuorumFixture(t *testing.T) (*BrokerFSM, []ISRCatchupProof) {
	t.Helper()
	f := newEmptyISRRecoveryFSM(t, 3)
	definition := topic.DefaultDefinition(config.ConsumerOffsetsTopicName, nil)
	definition.Policy.CleanupPolicy = config.CleanupPolicyCompact
	definition.Partitions, definition.ReplicationFactor = 1, 3
	f.topicState[definition.Name] = &definition
	f.partitionMetadata[definition.Name+"-0"] = f.partitionMetadata["orders-0"]
	delete(f.partitionMetadata, "orders-0")
	f.consumerEmptyISRActivated = true
	f.consumerEmptyISRMinISR = 2
	for _, broker := range f.brokers {
		broker.ConsumerRecoveryDefaultMinISR = 2
	}
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	require.NoError(t, err)
	var proofs []ISRCatchupProof
	for index, broker := range []string{"node-1", "node-2", "node-3"} {
		proof := emptyISRLineageProof(f, broker, 3, "")
		proof.Topic = definition.Name
		proof.LineagePrefix = nil
		proof.RecoveryProtocol = ConsumerEmptyISRRecoveryProtocolVersion
		proof.RetainedPrefix = &disk.RetainedPrefix{
			Version: 1, Start: 0, End: 3,
			Digest: strings.Repeat(string(rune('a'+index)), 64), HistoryDigest: strings.Repeat("d", 64),
		}
		proof.ConsumerHistory = &ConsumerEmptyISRProof{
			AuthorityDigest:     authority,
			HistoryVectorDigest: strings.Repeat("e", 64),
			ReplayDigest:        strings.Repeat("f", 64),
			LocalWitnessID:      strings.Repeat(string(rune('a'+index)), 64),
		}
		proofs = append(proofs, proof)
	}
	return f, proofs
}

func TestEmptyISRConsumerHistoryFencesStaleRaftAuthority(t *testing.T) {
	key := config.ConsumerOffsetsTopicName + "-0"
	for _, test := range []struct {
		name   string
		change func(*BrokerFSM)
	}{
		{"leader epoch", func(f *BrokerFSM) { f.partitionMetadata[key].LeaderEpoch++ }},
		{"HWM", func(f *BrokerFSM) { f.partitionMetadata[key].CommittedHWM++ }},
		{"assignment", func(f *BrokerFSM) { f.partitionMetadata[key].Replicas = []string{"node-2", "node-1", "node-3"} }},
		{"ISR revision", func(f *BrokerFSM) { f.partitionMetadata[key].ISRRevision++ }},
		{"broker incarnation", func(f *BrokerFSM) { f.brokers["node-1"].IncarnationEpoch++ }},
		{"consumer state authority", func(f *BrokerFSM) { f.consumerEmptyISRRevision++ }},
		{"topic lifecycle", func(f *BrokerFSM) { f.topicState[config.ConsumerOffsetsTopicName].LifecycleEpoch++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, proofs := consumerEmptyISRQuorumFixture(t)
			command, ready, err := f.BuildISREmptyRecoveryCommand(proofs[:2])
			require.NoError(t, err)
			require.True(t, ready)
			test.change(f)
			_, ready, err = f.BuildISREmptyRecoveryCommand(proofs[:2])
			require.NoError(t, err)
			require.False(t, ready)
			require.Error(t, applyEmptyISRRecovery(t, f, command).(error))
			require.Empty(t, f.GetPartitionMetadata(key).ISR)
		})
	}
}

func TestEmptyISRConsumerHistoryConflictingWitnessesFailClosed(t *testing.T) {
	f, proofs := consumerEmptyISRQuorumFixture(t)
	changed := proofs[2]
	copy := *changed.ConsumerHistory
	copy.ReplayDigest = strings.Repeat("a", 64)
	changed.ConsumerHistory = &copy
	_, ready, err := f.BuildISREmptyRecoveryCommand([]ISRCatchupProof{proofs[0], proofs[1], changed})
	require.ErrorContains(t, err, "conflicting replay")
	require.False(t, ready)
	copy = *proofs[2].ConsumerHistory
	copy.HistoryVectorDigest = strings.Repeat("b", 64)
	changed.ConsumerHistory = &copy
	_, ready, err = f.BuildISREmptyRecoveryCommand([]ISRCatchupProof{proofs[0], changed})
	require.NoError(t, err)
	require.False(t, ready)
	changed.BrokerID, changed.IncarnationID, changed.IncarnationEpoch = proofs[0].BrokerID, proofs[0].IncarnationID, proofs[0].IncarnationEpoch
	_, ready, err = f.BuildISREmptyRecoveryCommand([]ISRCatchupProof{proofs[0], proofs[1], changed})
	require.ErrorContains(t, err, "one broker")
	require.False(t, ready)
}

func TestEmptyISRConsumerHistoryConflictPersistsAcrossLeaderRestart(t *testing.T) {
	f, proofs := consumerEmptyISRQuorumFixture(t)
	delete(f.topicState, "orders")
	f.consumerHistoryActivated = true
	f.consumerEmptyISRRevision, f.applied = 1, 1
	for _, broker := range f.brokers {
		broker.LifecycleProtocol = BrokerProtocolVersionCurrent
		broker.Addr = broker.ID + ":9001"
	}
	authority, _, err := f.consumerEmptyISRAuthorityLocked()
	require.NoError(t, err)
	for _, proof := range proofs {
		proof.ConsumerHistory.AuthorityDigest = authority
	}
	command, ready, err := f.BuildISREmptyRecoveryCommand(proofs[:2])
	require.NoError(t, err)
	require.True(t, ready)
	proofs[2].ConsumerHistory.ReplayDigest = strings.Repeat("c", 64)
	_, ready, err = f.BuildISREmptyRecoveryCommand(proofs)
	require.False(t, ready)
	var conflict *ConsumerEmptyISRConflictError
	require.ErrorAs(t, err, &conflict)
	data, err := json.Marshal(conflict)
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Index: 2, Data: append([]byte("CONSUMER_EMPTY_ISR_CONFLICT:"), data...)}))
	commandData, err := json.Marshal(command)
	require.NoError(t, err)
	require.ErrorIs(t, f.Apply(&raft.Log{Index: 3, Data: append([]byte("ISR_EMPTY_RECOVER:"), commandData...)}).(error), errConsumerEmptyISRConflict)
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	var encoded bytes.Buffer
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: &encoded}))
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(encoded.Bytes()))))
	require.Equal(t, authority, restored.consumerEmptyISRConflictAuthority)
	require.ErrorIs(t, restored.ValidateEmptyISRRecoveryProof(proofs[0]), errConsumerEmptyISRConflict)
	_, ready, err = restored.BuildISREmptyRecoveryCommand(proofs[:2])
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, restored.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-0").ISR)
}

func consumerEmptyISRRecords(t *testing.T, partition int, end uint64, diverge bool) ([]types.Message, []disk.ConsumerHistoryGap) {
	t.Helper()
	records := make([]types.Message, end)
	hashes := make([]disk.ConsumerHistoryGap, end)
	group := fmt.Sprintf("group-%d", partition)
	for i := range records {
		record := coordinator.ConsumerMetadataRecord{
			Version: coordinator.ConsumerMetadataRecordVersion,
			Type:    coordinator.ConsumerMetadataRecordOffsetSnapshot,
			Group:   group, Topic: "orders", Epoch: 1,
			Revision: uint64(i), Offsets: []coordinator.OffsetItem{{Partition: 0, Offset: uint64(i)}},
			Timestamp: time.Unix(int64(i+1), 0).UTC(),
		}
		if i == 0 {
			record.Type, record.PartitionCount, record.Revision, record.Offsets = coordinator.ConsumerMetadataRecordRegistration, 1, 0, nil
		}
		if diverge && i == len(records)-1 {
			record.Offsets[0].Offset += 1
		}
		if i == 1 || i == 2 || i == 3 {
			record.Group = fmt.Sprintf("deleted-%d", partition)
			record.Type, record.PartitionCount, record.Revision, record.Offsets = coordinator.ConsumerMetadataRecordRegistration, 1, 0, nil
			if i == 2 {
				record.Type, record.PartitionCount, record.Epoch = coordinator.ConsumerMetadataRecordTombstone, 0, 2
			}
			if i == 3 {
				record.Group = fmt.Sprintf("transactional-%d", partition)
			}
		}
		if i == 4 || i == 6 || i == 8 {
			record.Group = fmt.Sprintf("transactional-%d", partition)
			record.Revision = uint64(i)
			record.Offsets = []coordinator.OffsetItem{{Partition: 0, Offset: 42}}
			if i != 8 {
				record.Version = coordinator.ConsumerMetadataRecordVersionTransactionHistory
				record.Type = coordinator.ConsumerMetadataRecordTransactionalOffsetSnapshot
				record.TransactionalID = fmt.Sprintf("transaction-%d-%d", partition, i)
				record.ProducerID, record.ProducerEpoch, record.CoordinatorEpoch = record.TransactionalID, 1, 7
			}
		}
		payload, key, err := coordinator.EncodeConsumerMetadataRecord(record)
		require.NoError(t, err)
		records[i] = types.Message{Offset: uint64(i), LeaderEpoch: 7, Key: key, Payload: string(payload)}
		if i == 4 || i == 6 {
			records[i].TransactionalID, records[i].ProducerID, records[i].Epoch = record.TransactionalID, record.ProducerID, 1
			records[i].SeqNum, records[i].TransactionState = 1, types.TransactionStateOpen
		}
		if i == 5 || i == 7 {
			marker := types.TransactionMarkerCommit
			state := types.TransactionStateCommitted
			if i == 7 {
				marker, state = types.TransactionMarkerAbort, types.TransactionStateAborted
			}
			tx := fmt.Sprintf("transaction-%d-%d", partition, i-1)
			controlKey, controlValue, err := types.TransactionMarkerControlBytes(marker, 7)
			require.NoError(t, err)
			records[i] = types.Message{Offset: uint64(i), LeaderEpoch: 7, Payload: types.TransactionControlMarkerPayload,
				TransactionalID: tx, ProducerID: fmt.Sprintf("txn-history:%s:%s", tx, marker), Epoch: 1, SeqNum: 7,
				TransactionMarker: marker, TransactionState: state, ControlBatchType: types.ControlBatchTransaction,
				ControlBatchVersion: types.ControlBatchVersionCursusV2, ControlBatchCoordinatorEpoch: 7,
				ControlBatchKey: controlKey, ControlBatchValue: controlValue}
		}
		m := records[i]
		data, err := util.SerializeDiskMessage(types.DiskMessage{
			Topic: config.ConsumerOffsetsTopicName, Partition: int32(partition), Offset: m.Offset,
			LeaderEpoch: m.LeaderEpoch, Key: m.Key, Payload: m.Payload, ProducerID: m.ProducerID, SeqNum: m.SeqNum, Epoch: m.Epoch,
			TransactionalID: m.TransactionalID, TransactionMarker: m.TransactionMarker, TransactionState: m.TransactionState,
			ControlBatchType: m.ControlBatchType, ControlBatchVersion: m.ControlBatchVersion,
			ControlBatchCoordinatorEpoch: m.ControlBatchCoordinatorEpoch, ControlBatchKey: m.ControlBatchKey, ControlBatchValue: m.ControlBatchValue,
		})
		require.NoError(t, err)
		digest := sha256.Sum256(data)
		hashes[i] = disk.ConsumerHistoryGap{Offset: uint64(i), Digest: hex.EncodeToString(digest[:])}
	}
	return records, hashes
}

type consumerEmptyISRFixture struct {
	state    *BrokerFSM
	restart  func()
	work     func() disk.RetainedPrefixWork
	damage   func(bool)
	delay    *consumerEmptyISRDelay
	original map[int]string
}

// Compute independently from the complete, pre-compaction synthetic record
// hashes. This fixture never reconstructs the expectation from retained data.
func consumerEmptyISRExpectedHistory(t *testing.T, hashes []disk.ConsumerHistoryGap) string {
	t.Helper()
	chain := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("cursus-consumer-history-prefix-v1\x00"), 0))
	for _, record := range hashes {
		digest, err := hex.DecodeString(record.Digest)
		require.NoError(t, err)
		require.Len(t, digest, sha256.Size)
		var entry [2 * sha256.Size]byte
		copy(entry[:sha256.Size], chain[:])
		copy(entry[sha256.Size:], digest)
		chain = sha256.Sum256(entry[:])
	}
	final := binary.BigEndian.AppendUint64([]byte("cursus-consumer-history-prefix-end-v1\x00"), uint64(len(hashes)))
	digest := sha256.Sum256(append(final, chain[:]...))
	return hex.EncodeToString(digest[:])
}

type consumerEmptyISRDelay struct {
	nanos atomic.Int64
	calls atomic.Uint64
}

func (d *consumerEmptyISRDelay) wait(ctx context.Context) error {
	duration := time.Duration(d.nanos.Load())
	if duration <= 0 {
		return ctx.Err()
	}
	d.calls.Add(1)
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type consumerEmptyISRDelayedStorage struct {
	*disk.DiskHandler
	delay *consumerEmptyISRDelay
}

func (s *consumerEmptyISRDelayedStorage) RetainedPrefixContext(ctx context.Context, start, end uint64) (disk.RetainedPrefixResult, error) {
	if err := s.delay.wait(ctx); err != nil {
		return disk.RetainedPrefixResult{}, err
	}
	return s.DiskHandler.RetainedPrefixContext(ctx, start, end)
}
func (s *consumerEmptyISRDelayedStorage) ConsumerHistoryPrefixDigestPaced(ctx context.Context, start, end, rate uint64) (string, disk.ContentGeneration, error) {
	if err := s.delay.wait(ctx); err != nil {
		return "", disk.ContentGeneration{}, err
	}
	return s.DiskHandler.ConsumerHistoryPrefixDigestPaced(ctx, start, end, rate)
}
func (s *consumerEmptyISRDelayedStorage) ReadRetainedPage(ctx context.Context, start, end uint64, records, bytes int) (disk.RetainedPage, error) {
	if err := s.delay.wait(ctx); err != nil {
		return disk.RetainedPage{}, err
	}
	return s.DiskHandler.ReadRetainedPage(ctx, start, end, records, bytes)
}

type consumerEmptyISRDelayedProvider struct {
	*disk.DiskManager
	delay *consumerEmptyISRDelay
}

func (p consumerEmptyISRDelayedProvider) GetHandler(name string, partition int) (types.StorageHandler, error) {
	handler, err := p.DiskManager.GetHandler(name, partition)
	if err != nil {
		return nil, err
	}
	return &consumerEmptyISRDelayedStorage{handler.(*disk.DiskHandler), p.delay}, nil
}
func (p consumerEmptyISRDelayedProvider) GetHandlerWithPolicy(name string, partition int, cleanup string, hours int, bytes int64) (types.StorageHandler, error) {
	handler, err := p.DiskManager.GetHandlerWithPolicy(name, partition, cleanup, hours, bytes)
	if err != nil {
		return nil, err
	}
	return &consumerEmptyISRDelayedStorage{handler.(*disk.DiskHandler), p.delay}, nil
}

type consumerEmptyISRFixtureFault uint8

const (
	consumerEmptyISRHealthy consumerEmptyISRFixtureFault = iota
	consumerEmptyISROmitLatest
	consumerEmptyISRDifferentHistory
)

func consumerEmptyISRReplica(t *testing.T, index int, ends []uint64, lag uint64, fault consumerEmptyISRFixtureFault) consumerEmptyISRFixture {
	t.Helper()
	return consumerEmptyISRReplicaAt(t, t.TempDir(), index, ends, lag, fault, nil)
}

func consumerEmptyISRReplicaAt(t *testing.T, directory string, index int, ends []uint64, lag uint64, fault consumerEmptyISRFixtureFault, assigned []bool) consumerEmptyISRFixture {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.LogDir, cfg.EnabledDistribution, cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = directory, true, 1, 0.1
	dm := disk.NewDiskManager(cfg)
	delay := &consumerEmptyISRDelay{}
	tm := topic.NewTopicManager(cfg, consumerEmptyISRDelayedProvider{dm, delay}, nil)
	cd, err := coordinator.NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, tm)
	require.NoError(t, err)
	t.Cleanup(func() { cd.Stop(); tm.Stop(); dm.CloseAllHandlers() })
	state := newEmptyISRRecoveryFSM(t, 0)
	state.tm, state.cd = tm, cd
	state.consumerHistoryActivated, state.consumerEmptyISRActivated = true, true
	state.consumerEmptyISRMinISR = 2
	for _, broker := range state.brokers {
		broker.ConsumerRecoveryDefaultMinISR = 2
	}
	for id, broker := range state.brokers {
		broker.Addr = id + ":9001"
		broker.LifecycleProtocol = BrokerProtocolVersionCurrent
	}
	local := tm.GetTopic(config.ConsumerOffsetsTopicName)
	definition := local.Definition()
	state.topicState[definition.Name] = &definition
	delete(state.topicState, "orders")
	delete(state.partitionMetadata, "orders-0")
	original := make(map[int]string, len(ends))
	for partition, end := range ends {
		p, err := local.GetPartition(partition)
		require.NoError(t, err)
		localEnd := end
		if partition == 2 {
			localEnd -= lag
		}
		if assigned != nil && !assigned[partition] {
			localEnd = 0
		}
		if end > 0 {
			records, hashes := consumerEmptyISRRecords(t, partition, end, fault == consumerEmptyISRDifferentHistory)
			original[partition] = consumerEmptyISRExpectedHistory(t, hashes)
			if localEnd == 0 {
				records, hashes = nil, nil
			}
			// Simulate independent certified compaction ranges with different
			// retained subsets and segment boundaries.
			chunk := uint64(11 + index*7)
			if end > 1024 {
				chunk = uint64(1024 - index*173)
			}
			for from := uint64(0); from < localEnd; {
				to := min(from+chunk, localEnd)
				var retained []types.Message
				var evidence []disk.ConsumerHistoryGap
				for offset := from; offset < to; offset++ {
					keep := offset == 0 || offset == localEnd-1 || offset%uint64(2+index) == 0
					if end > 1024 {
						keep = offset == 0 || offset == localEnd-1 || offset%uint64(31+index*18) == 0
					}
					keep = keep || offset <= 8
					if fault == consumerEmptyISROmitLatest && offset == localEnd-1 {
						keep = false
					}
					if keep {
						retained = append(retained, records[offset])
					} else {
						evidence = append(evidence, hashes[offset])
					}
				}
				require.NoError(t, p.ReplicaAppendCompactedRangeWithHistory(retained, to, evidence))
				from = to
			}
		}
		require.NoError(t, p.ApplyReplicaHWM(localEnd))
		p.FlushDisk()
		state.partitionMetadata[fmt.Sprintf("%s-%d", definition.Name, partition)] = &PartitionMetadata{
			Leader: "node-3", LeaderEpoch: 7, LifecycleEpoch: definition.LifecycleEpoch,
			CommittedHWM: end, CommittedHWMKnown: true, PartitionCount: len(ends),
			Replicas: []string{"node-1", "node-2", "node-3"},
		}
		if partition < 2 {
			state.partitionMetadata[fmt.Sprintf("%s-%d", definition.Name, partition)].ISR = []string{"node-1", "node-2", "node-3"}
		}
	}
	// Recover each replica from its own physical files before producing a
	// witness. No process-local digest/checkpoint survives this restart.
	reopen := func(mutate func()) {
		localEnds := make([]uint64, len(ends))
		for partition := range ends {
			p, err := tm.GetTopic(definition.Name).GetPartition(partition)
			require.NoError(t, err)
			localEnds[partition] = p.NextOffset()
		}
		cd.Stop()
		tm.Stop()
		dm.CloseAllHandlers()
		if mutate != nil {
			mutate()
		}
		dm = disk.NewDiskManager(cfg)
		tm = topic.NewTopicManager(cfg, consumerEmptyISRDelayedProvider{dm, delay}, nil)
		cd, err = coordinator.NewCoordinatorAwaitingDistributedRecovery(context.Background(), cfg, tm)
		require.NoError(t, err)
		state.tm, state.cd = tm, cd
		state.consumerEmptyISRReplay = nil
		state.consumerEmptyISRCache = nil
		state.consumerEmptyISRFailure = consumerEmptyISRFailure{}
		for partition, end := range localEnds {
			p, err := tm.GetTopic(definition.Name).GetPartition(partition)
			require.NoError(t, err)
			require.Equal(t, end, p.NextOffset())
			require.NoError(t, p.ApplyReplicaHWM(end))
		}
	}
	restart := func() { reopen(nil) }
	restart()
	work := func() disk.RetainedPrefixWork {
		var work disk.RetainedPrefixWork
		for partition := range ends {
			handler, err := dm.GetHandler(definition.Name, partition)
			require.NoError(t, err)
			w := handler.(*disk.DiskHandler).RetainedPrefixWorkSnapshot()
			work.BytesRead += w.BytesRead
			work.HistoryEvidenceBytes += w.HistoryEvidenceBytes
			work.HistoryHashBytes += w.HistoryHashBytes
			work.CanonicalBytes += w.CanonicalBytes
			work.DecodedFrames += w.DecodedFrames
			work.CacheHits += w.CacheHits
			work.CacheMisses += w.CacheMisses
			work.SyncCalls += w.SyncCalls
		}
		return work
	}
	damage := func(remove bool) {
		handler, err := dm.GetHandler(definition.Name, 2)
		require.NoError(t, err)
		files, err := filepath.Glob(handler.(*disk.DiskHandler).GetSegmentPath(0) + ".compacted-*.history")
		require.NoError(t, err)
		require.Len(t, files, 1)
		reopen(func() {
			if remove {
				require.NoError(t, os.Remove(files[0]))
			} else {
				data, err := os.ReadFile(files[0])
				require.NoError(t, err)
				data[len(data)-1] ^= 1
				require.NoError(t, os.WriteFile(files[0], data, 0600))
			}
		})
	}
	return consumerEmptyISRFixture{state: state, restart: restart, work: work, damage: damage, delay: delay, original: original}
}

func TestEmptyISRConsumerHistoryRealCompactedReplicas(t *testing.T) {
	runEmptyISRConsumerHistoryReplicas(t, []uint64{0, 0, 45, 155})
}

func TestEmptyISRConsumerHistoryIncidentScale(t *testing.T) {
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE") != "1" {
		t.Skip("set RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE=1 to exercise exact incident watermarks")
	}
	runEmptyISRConsumerHistoryReplicas(t, []uint64{0, 0, 45608, 155916})
}

type consumerRecoveryProcessSample struct {
	Kind             string
	Read, Write, RSS uint64
}
type consumerRecoveryMemoryPeak struct{ Heap, RSS uint64 }

func logConsumerRecoveryProcess(t *testing.T, phase string, before consumerRecoveryProcessSample, peak consumerRecoveryMemoryPeak) {
	t.Helper()
	after := sampleConsumerRecoveryProcess()
	if before.Kind == "" || before.Kind != after.Kind || after.Read < before.Read || after.Write < before.Write {
		t.Logf("%s process I/O unavailable", phase)
		return
	}
	t.Logf("%s process I/O: kind=%s read_bytes=%d write_bytes=%d sampled_peak_rss_bytes=%d", phase, after.Kind, after.Read-before.Read, after.Write-before.Write, max(peak.RSS, after.RSS))
}

// Sample Go live heap and process RSS during a phase; final heap and cumulative allocations also
// appear in the results. This is a sampled maximum, not a process RSS measure.
func sampleConsumerEmptyISRHeap(t *testing.T) func() consumerRecoveryMemoryPeak {
	t.Helper()
	stop := make(chan struct{})
	done := make(chan struct{})
	var peak consumerRecoveryMemoryPeak
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		var memory runtime.MemStats
		for {
			runtime.ReadMemStats(&memory)
			peak.Heap = max(peak.Heap, memory.HeapAlloc)
			peak.RSS = max(peak.RSS, sampleConsumerRecoveryProcess().RSS)
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	finish := func() consumerRecoveryMemoryPeak { once.Do(func() { close(stop); <-done }); return peak }
	t.Cleanup(func() { finish() })
	return finish
}

func runEmptyISRConsumerHistoryReplicas(t *testing.T, ends []uint64) {
	t.Helper()
	ctx := context.Background()
	fixtures := []consumerEmptyISRFixture{
		consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy),
		consumerEmptyISRReplica(t, 1, ends, 7, consumerEmptyISRHealthy),
		consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISRHealthy),
	}
	states := []*BrokerFSM{fixtures[0].state, fixtures[1].state, fixtures[2].state}
	for _, fixture := range fixtures {
		fixture.delay.nanos.Store(int64(5 * time.Millisecond))
	}
	runtime.GC()
	started := time.Now()
	processStart := sampleConsumerRecoveryProcess()
	peakHeap := sampleConsumerEmptyISRHeap(t)
	var oldRuntime, newRuntime runtime.MemStats
	runtime.ReadMemStats(&oldRuntime)
	// Reproduce the old decision on the same restarted physical layouts.
	var legacy []ISRCatchupProof
	for _, index := range []int{0, 2} {
		state := states[index]
		state.consumerEmptyISRActivated = false
		proofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, fmt.Sprintf("node-%d", index+1))
		require.NoError(t, err)
		require.Len(t, proofs, 2)
		legacy = append(legacy, proofs[0])
	}
	_, ready, err := states[0].BuildISREmptyRecoveryCommand(legacy)
	require.NoError(t, err)
	require.False(t, ready, "legacy physical-prefix quorum must remain unavailable")
	runtime.ReadMemStats(&newRuntime)
	legacyPeak := peakHeap()
	t.Logf("legacy first quorum attempt: elapsed=%s allocated_bytes=%d sampled_peak_heap_bytes=%d result=unavailable", time.Since(started), newRuntime.TotalAlloc-oldRuntime.TotalAlloc, max(legacyPeak.Heap, newRuntime.HeapAlloc))
	logConsumerRecoveryProcess(t, "legacy", processStart, legacyPeak)
	for i, fixture := range fixtures {
		t.Logf("legacy broker=%d delayed_storage_calls=%d prefix_work=%+v", i, fixture.delay.calls.Load(), fixture.work())
		if i != 1 {
			require.Positive(t, fixture.delay.calls.Load())
		}
		fixture.restart()
		fixture.delay.calls.Store(0)
		fixture.state.consumerEmptyISRActivated = true
	}
	runtime.GC()
	started = time.Now()
	processStart = sampleConsumerRecoveryProcess()
	peakHeap = sampleConsumerEmptyISRHeap(t)
	runtime.ReadMemStats(&oldRuntime)
	var proofs [][]ISRCatchupProof
	for i, state := range states {
		batch, err := state.BuildEmptyISRRecoveryProofsContext(ctx, fmt.Sprintf("node-%d", i+1))
		if i == 1 {
			require.ErrorContains(t, err, "committed coverage")
			require.Empty(t, batch)
		} else {
			require.NoError(t, err)
			require.Len(t, batch, 2)
			for _, proof := range batch {
				require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(proof) }, time.Second, time.Millisecond)
			}
		}
		if state.consumerEmptyISRReplay != nil {
			t.Logf("certified broker=%d replay_records=%d replay_decoded_bytes=%d prefix_work=%+v", i,
				state.consumerEmptyISRReplay.reader.records, state.consumerEmptyISRReplay.reader.bytes, fixtures[i].work())
		}
		proofs = append(proofs, batch)
	}
	for _, partition := range []int{2, 3} {
		left, right := proofs[0][partition-2], proofs[2][partition-2]
		require.NotEqual(t, left.RetainedPrefix.Digest, right.RetainedPrefix.Digest)
		require.Equal(t, left.RetainedPrefix.HistoryDigest, right.RetainedPrefix.HistoryDigest)
		require.Equal(t, fixtures[0].original[partition], left.RetainedPrefix.HistoryDigest)
		require.Equal(t, emptyISRProofIdentity(left), emptyISRProofIdentity(right))
		require.NotEqual(t, left.ConsumerHistory.LocalWitnessID, right.ConsumerHistory.LocalWitnessID)
	}
	command, ready, err := states[0].BuildISREmptyRecoveryCommand([]ISRCatchupProof{proofs[0][0], proofs[2][0]})
	require.NoError(t, err)
	require.True(t, ready)
	for _, state := range states {
		require.Nil(t, applyEmptyISRRecovery(t, state, command))
	}
	require.Equal(t, []string{"node-1", "node-3"}, states[0].GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR)
	// Old proofs for another partition must not survive this vector change.
	_, ready, err = states[0].BuildISREmptyRecoveryCommand([]ISRCatchupProof{proofs[0][1], proofs[2][1]})
	require.NoError(t, err)
	require.False(t, ready)
	catchUpConsumerEmptyISRReplica(t, states, 2, 1)
	// The new vector must be proven again. The former lagging broker has now
	// restored its coverage and can independently vote on partition 3.
	var nextProofs []ISRCatchupProof
	for i, state := range states {
		batch, err := state.BuildEmptyISRRecoveryProofsContext(ctx, fmt.Sprintf("node-%d", i+1))
		require.NoError(t, err)
		require.Len(t, batch, 1)
		require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(batch[0]) }, time.Second, time.Millisecond)
		reader := state.consumerEmptyISRReplay.reader
		t.Logf("refreshed certified broker=%d reused_partitions=%d suffix_partitions=%d reused_replay=%t replay_records=%d replay_decoded_bytes=%d cache_bytes=%d", i, reader.reused, reader.suffix, reader.replayReused, reader.records, reader.bytes, reader.cacheBytes)
		nextProofs = append(nextProofs, batch[0])
	}
	command, ready, err = states[0].BuildISREmptyRecoveryCommand(nextProofs)
	require.NoError(t, err)
	require.True(t, ready)
	for _, state := range states {
		require.Nil(t, applyEmptyISRRecovery(t, state, command))
	}
	catchUpConsumerEmptyISRReplica(t, states, 3, 2)
	for index, state := range states {
		state.releaseStaleConsumerEmptyISRReplay()
		for p, end := range ends {
			meta := state.GetPartitionMetadata(fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, p))
			require.Len(t, meta.ISR, 3)
			require.Equal(t, end, meta.CommittedHWM)
		}
		fixtures[index].restart()
		replay, err := state.buildConsumerEmptyISRReplay(ctx)
		require.NoError(t, err)
		require.Equal(t, proofs[0][0].ConsumerHistory.HistoryVectorDigest, replay.proof.HistoryVectorDigest)
		require.Equal(t, proofs[0][0].ConsumerHistory.ReplayDigest, replay.proof.ReplayDigest)
		release, err := state.cd.BeginConsumerMetadataRecovery(ctx)
		require.NoError(t, err)
		prepared, err := state.cd.PrepareFullConsumerMetadataReplay(replay.reader)
		require.NoError(t, err)
		require.NoError(t, state.cd.ApplyFullConsumerMetadataReplayAndComplete(prepared))
		release()
		groups := state.cd.ExportState()
		for _, p := range []int{2, 3} {
			require.Equal(t, ends[p]-1, groups[fmt.Sprintf("group-%d", p)].Offsets["orders"][0])
			require.True(t, groups[fmt.Sprintf("deleted-%d", p)].Deleted)
			require.Equal(t, uint64(2), groups[fmt.Sprintf("deleted-%d", p)].RegistrationEpoch)
			require.Equal(t, uint64(42), groups[fmt.Sprintf("transactional-%d", p)].Offsets["orders"][0])
			visible, err := replay.reader.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, p, 4, 4)
			require.NoError(t, err)
			require.Len(t, visible, 1)
			require.Equal(t, uint64(4), visible[0].Offset, "abort and control markers must be hidden")
		}
	}
	runtime.ReadMemStats(&newRuntime)
	certifiedPeak := peakHeap()
	t.Logf("certified recovery: elapsed=%s allocated_bytes=%d heap_bytes=%d sampled_peak_heap_bytes=%d result=3/3", time.Since(started), newRuntime.TotalAlloc-oldRuntime.TotalAlloc, newRuntime.HeapAlloc, max(certifiedPeak.Heap, newRuntime.HeapAlloc))
	logConsumerRecoveryProcess(t, "certified", processStart, certifiedPeak)
	for i, fixture := range fixtures {
		t.Logf("certified final broker=%d delayed_storage_calls=%d prefix_work=%+v", i, fixture.delay.calls.Load(), fixture.work())
		require.Positive(t, fixture.delay.calls.Load())
	}
	// Exercise a new coordinator offset commit through an acknowledged synthetic
	// replication writer, then independently reopen and replay each disk.
	newOffset := ends[2] + 1000
	states[0].cd.SetRoutedOffsetRecordWriter(func(record coordinator.ConsumerMetadataRecord) error {
		payload, key, err := coordinator.EncodeConsumerMetadataRecord(record)
		if err != nil {
			return err
		}
		for _, state := range states {
			meta := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-2")
			p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
			if err != nil {
				return err
			}
			message := types.Message{Offset: ends[2], LeaderEpoch: int64(meta.LeaderEpoch), Key: key, Payload: string(payload)}
			if err := p.ReplicaAppendWithMode([]types.Message{message}, true); err != nil {
				return err
			}
		}
		for _, state := range states {
			meta := state.GetPartitionMetadata(config.ConsumerOffsetsTopicName + "-2")
			command := partitionCommitCommand{
				Topic: config.ConsumerOffsetsTopicName, Partition: 2, Leader: meta.Leader, LeaderEpoch: meta.LeaderEpoch,
				LifecycleEpoch: meta.LifecycleEpoch, HWM: ends[2] + 1,
			}
			data, err := json.Marshal(command)
			if err != nil {
				return err
			}
			if res := state.Apply(&raft.Log{Data: append([]byte("PARTITION_COMMIT:"), data...)}); res != nil {
				return res.(error)
			}
		}
		states[0].cd.RecordConsumerMetadataSource(record.Group, 2)
		return nil
	})
	require.NoError(t, states[0].cd.CommitOffset("group-2", "orders", 0, newOffset))
	for _, fixture := range fixtures {
		fixture.restart()
		state := fixture.state
		p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
		require.NoError(t, err)
		oldDigest, _, err := p.ReplicaConsumerHistoryDigestPaced(ctx, 0, ends[2], 8<<20)
		require.NoError(t, err)
		require.Equal(t, proofs[0][0].RetainedPrefix.HistoryDigest, oldDigest)
		require.Equal(t, ends[2]+1, state.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").CommittedHWM)
		replay, err := state.buildConsumerEmptyISRReplay(ctx)
		require.NoError(t, err)
		release, err := state.cd.BeginConsumerMetadataRecovery(ctx)
		require.NoError(t, err)
		prepared, err := state.cd.PrepareFullConsumerMetadataReplay(replay.reader)
		require.NoError(t, err)
		require.NoError(t, state.cd.ApplyFullConsumerMetadataReplayAndComplete(prepared))
		release()
		groups := state.cd.ExportState()
		require.Equal(t, newOffset, groups["group-2"].Offsets["orders"][0])
		require.True(t, groups["deleted-2"].Deleted)
		require.Equal(t, uint64(42), groups["transactional-2"].Offsets["orders"][0])
	}
	t.Logf("new coordinator offset commit=%d confirmed after all three reopened", newOffset)
}

func TestEmptyISRConsumerHistoryRejectsMissingOrAlteredEvidence(t *testing.T) {
	for _, remove := range []bool{true, false} {
		t.Run(fmt.Sprintf("missing=%t", remove), func(t *testing.T) {
			fixture := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy)
			fixture.damage(remove)
			proofs, err := fixture.state.BuildEmptyISRRecoveryProofsContext(context.Background(), "node-1")
			require.ErrorIs(t, err, disk.ErrConsumerHistoryProofUnavailable)
			require.Empty(t, proofs)
			require.Empty(t, fixture.state.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR)
		})
	}
}

func TestEmptyISRConsumerHistoryRejectsEqualHistoryDifferentReplay(t *testing.T) {
	ctx := context.Background()
	ends := []uint64{0, 0, 45, 155}
	left := consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy).state
	right := consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISROmitLatest).state
	a, err := left.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	b, err := right.BuildEmptyISRRecoveryProofsContext(ctx, "node-3")
	require.NoError(t, err)
	require.Equal(t, a[0].RetainedPrefix.HistoryDigest, b[0].RetainedPrefix.HistoryDigest)
	require.Equal(t, a[0].ConsumerHistory.HistoryVectorDigest, b[0].ConsumerHistory.HistoryVectorDigest)
	require.NotEqual(t, a[0].ConsumerHistory.ReplayDigest, b[0].ConsumerHistory.ReplayDigest)
	_, ready, err := left.BuildISREmptyRecoveryCommand([]ISRCatchupProof{a[0], b[0]})
	require.ErrorContains(t, err, "conflicting replay")
	require.False(t, ready)
	require.Empty(t, left.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR)
}

func TestEmptyISRConsumerHistoryRejectsDifferentCommittedRecordsAtSameHWM(t *testing.T) {
	ctx := context.Background()
	ends := []uint64{0, 0, 45, 155}
	left := consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy).state
	right := consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISRDifferentHistory).state
	a, err := left.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	b, err := right.BuildEmptyISRRecoveryProofsContext(ctx, "node-3")
	require.NoError(t, err)
	require.Equal(t, a[0].CommittedHWM, b[0].CommittedHWM)
	require.NotEqual(t, a[0].RetainedPrefix.HistoryDigest, b[0].RetainedPrefix.HistoryDigest)
	_, ready, err := left.BuildISREmptyRecoveryCommand([]ISRCatchupProof{a[0], b[0]})
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, left.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR)
}

func TestEmptyISRConsumerHistoryTrimsOnlyUncommittedTailAndInvalidatesProof(t *testing.T) {
	ctx := context.Background()
	ends := []uint64{0, 0, 45, 155}
	state := consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy).state
	proofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
	require.NoError(t, err)
	record := coordinator.ConsumerMetadataRecord{
		Version: coordinator.ConsumerMetadataRecordVersion, Type: coordinator.ConsumerMetadataRecordOffsetSnapshot,
		Group: "group-2", Topic: "orders", Epoch: 1, Revision: 1000, Offsets: []coordinator.OffsetItem{{Partition: 0, Offset: 1000}},
		Timestamp: time.Unix(1000, 0).UTC(),
	}
	payload, key, err := coordinator.EncodeConsumerMetadataRecord(record)
	require.NoError(t, err)
	require.NoError(t, p.ReplicaAppendWithMode([]types.Message{{Offset: ends[2], LeaderEpoch: 7, Key: key, Payload: string(payload)}}, true))
	require.False(t, state.ConsumerEmptyISRProofStillLocal(proofs[0]))
	_, err = state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.ErrorIs(t, err, disk.ErrStaleContentGeneration)
	require.Equal(t, ends[2], p.NextOffset())
	require.Equal(t, ends[2], p.GetHWM())
	require.False(t, state.ConsumerEmptyISRProofStillLocal(proofs[0]))
	newProofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.Equal(t, proofs[0].ConsumerHistory.HistoryVectorDigest, newProofs[0].ConsumerHistory.HistoryVectorDigest)
	require.Equal(t, proofs[0].ConsumerHistory.ReplayDigest, newProofs[0].ConsumerHistory.ReplayDigest)
	require.NotEqual(t, proofs[0].ConsumerHistory.LocalWitnessID, newProofs[0].ConsumerHistory.LocalWitnessID)
}

func TestEmptyISRConsumerHistoryReincarnationRevokesRecoveredISR(t *testing.T) {
	f, proofs := consumerEmptyISRQuorumFixture(t)
	key := config.ConsumerOffsetsTopicName + "-0"
	command, ready, err := f.BuildISREmptyRecoveryCommand(proofs[:2])
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyEmptyISRRecovery(t, f, command))
	staleRefresh := f.GetPartitionMetadata(key)
	registration := *f.brokers["node-1"]
	registration.IncarnationID = "restarted-node-1"
	registration.LifecycleProtocol = BrokerProtocolVersionCurrent
	data, err := json.Marshal(registration)
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Data: append([]byte("REGISTER:"), data...)}))
	meta := f.GetPartitionMetadata(key)
	require.Equal(t, []string{"node-2"}, meta.ISR)
	require.Contains(t, meta.RecoveryReplicas, "node-1")
	require.Equal(t, uint64(3), meta.CommittedHWM)
	stalePayload, err := json.Marshal(staleRefresh)
	require.NoError(t, err)
	require.ErrorIs(t, f.Apply(&raft.Log{Data: append([]byte("PARTITION:"+key+":"), stalePayload...)}).(error), ErrPartitionCommitFenced)
	require.Equal(t, meta.ISR, f.GetPartitionMetadata(key).ISR)
	require.Equal(t, meta.RecoveryReplicas, f.GetPartitionMetadata(key).RecoveryReplicas)
	require.Error(t, f.ValidateEmptyISRRecoveryProof(proofs[0]))
}

func TestEmptyISRConsumerHistoryPublicationPinExpiresWithAuthority(t *testing.T) {
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy).state
	proofs, err := state.BuildEmptyISRRecoveryProofsContext(context.Background(), "node-1")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(proofs[0]) }, time.Second, time.Millisecond)
	require.NotNil(t, state.consumerEmptyISRReplay.pin)
	state.partitionMetadata[config.ConsumerOffsetsTopicName+"-2"].LeaderEpoch++
	require.False(t, state.ConsumerEmptyISRProofStillLocal(proofs[0]))
	state.releaseStaleConsumerEmptyISRReplay()
	require.Nil(t, state.consumerEmptyISRReplay)
}

func TestConsumerEmptyISRRevalidatesPinnedReplayAfterCoordinatorRecovery(t *testing.T) {
	ctx := t.Context()
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy).state
	old, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.NotEmpty(t, old)
	require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(old[0]) }, time.Second, time.Millisecond)
	previous := state.consumerEmptyISRReplay
	pin := previous.pin
	require.NotNil(t, pin)

	// Local admission recovery installs state and updates the coordinator's
	// work generation without changing any replicated partition authority.
	release, err := state.cd.BeginConsumerMetadataRecovery(ctx)
	require.NoError(t, err)
	prepared, err := state.cd.PrepareFullConsumerMetadataReplay(previous.reader)
	require.NoError(t, err)
	require.NoError(t, state.cd.ApplyFullConsumerMetadataReplayAndComplete(prepared))
	release()
	require.False(t, state.ConsumerEmptyISRProofStillLocal(old[0]))

	renewed, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.NotEmpty(t, renewed)
	require.Equal(t, old[0].ConsumerHistory.AuthorityDigest, renewed[0].ConsumerHistory.AuthorityDigest)
	require.Equal(t, old[0].ConsumerHistory.HistoryVectorDigest, renewed[0].ConsumerHistory.HistoryVectorDigest)
	require.Equal(t, old[0].ConsumerHistory.ReplayDigest, renewed[0].ConsumerHistory.ReplayDigest)
	require.NotEqual(t, old[0].ConsumerHistory.LocalWitnessID, renewed[0].ConsumerHistory.LocalWitnessID)
	require.Same(t, pin, state.consumerEmptyISRReplay.pin)
	require.Nil(t, previous.pin)
	require.False(t, state.ConsumerEmptyISRProofStillLocal(old[0]))
	require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(renewed[0]) }, time.Second, time.Millisecond)
}

func TestConsumerEmptyISRProofDoesNotPinOtherReplicasSpeculativeTail(t *testing.T) {
	ctx := t.Context()
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 5, 155}, 0, consumerEmptyISRHealthy).state
	proofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	var other ISRCatchupProof
	for _, proof := range proofs {
		if proof.Partition == 3 {
			other = proof
		}
	}
	require.NotNil(t, other.ConsumerHistory)
	p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
	require.NoError(t, err)
	records, _ := consumerEmptyISRRecords(t, 2, 6, false)
	require.NoError(t, p.ReplicaAppendWithMode(records[5:], true))
	require.Equal(t, uint64(5), p.GetHWM())
	require.False(t, state.ConsumerEmptyISRProofStillLocal(other))
	require.Nil(t, state.consumerEmptyISRReplay.pin)
}

func TestConsumerEmptyISRRejectsChangedPinnedReplay(t *testing.T) {
	ctx := t.Context()
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy).state
	proofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(proofs[0]) }, time.Second, time.Millisecond)
	previous := state.consumerEmptyISRReplay
	refreshed, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	refreshed.proof.ReplayDigest = "different-replay"
	pin := previous.pin
	require.False(t, refreshed.renewPinnedWitness(previous))
	require.Same(t, pin, previous.pin)
	require.Nil(t, refreshed.pin)
}

func TestConsumerEmptyISRReplayCacheRebindAndAppend(t *testing.T) {
	ctx := t.Context()
	fixture := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy)
	state := fixture.state
	first, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Positive(t, first.reader.records)
	state.consumerEmptyISRCache = first

	// An authority-only change cannot reuse the old wire proof, but the same
	// validated storage and coordinator state can be used for a new one.
	state.consumerEmptyISRRevision++
	refreshed, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.NotEqual(t, first.proof.AuthorityDigest, refreshed.proof.AuthorityDigest)
	require.NotEqual(t, first.proof.LocalWitnessID, refreshed.proof.LocalWitnessID)
	require.Equal(t, first.proof.ReplayDigest, refreshed.proof.ReplayDigest)
	require.Equal(t, 4, refreshed.reader.reused)
	require.True(t, refreshed.reader.replayReused)
	require.Zero(t, refreshed.reader.records)
	state.consumerEmptyISRCache = refreshed

	p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
	require.NoError(t, err)
	record := coordinator.ConsumerMetadataRecord{
		Version: coordinator.ConsumerMetadataRecordVersion, Type: coordinator.ConsumerMetadataRecordOffsetSnapshot,
		Group: "group-2", Topic: "orders", Epoch: 1, Revision: 1000, Offsets: []coordinator.OffsetItem{{Partition: 0, Offset: 1000}},
		Timestamp: time.Unix(1000, 0).UTC(),
	}
	payload, key, err := coordinator.EncodeConsumerMetadataRecord(record)
	require.NoError(t, err)
	require.NoError(t, p.ReplicaAppendWithMode([]types.Message{{Offset: 45, LeaderEpoch: 7, Key: key, Payload: string(payload)}}, true))
	require.NoError(t, p.ApplyReplicaHWM(46))
	state.partitionMetadata[config.ConsumerOffsetsTopicName+"-2"].CommittedHWM = 46
	advanced, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, 3, advanced.reader.reused)
	require.Equal(t, 1, advanced.reader.suffix)
	require.Equal(t, int64(1), advanced.reader.records)
	require.False(t, advanced.reader.replayReused)
	require.NotEqual(t, refreshed.proof.HistoryVectorDigest, advanced.proof.HistoryVectorDigest)
	require.NotEqual(t, refreshed.proof.ReplayDigest, advanced.proof.ReplayDigest)
	state.consumerEmptyISRCache = nil
	cold, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, cold.proof.HistoryVectorDigest, advanced.proof.HistoryVectorDigest)
	require.Equal(t, cold.proof.ReplayDigest, advanced.proof.ReplayDigest)
	require.Greater(t, cold.reader.records, advanced.reader.records)
	state.consumerEmptyISRCache = advanced
	for _, m := range state.partitionMetadata {
		m.ISR = append([]string(nil), m.Replicas...)
	}
	state.releaseStaleConsumerEmptyISRReplay()
	require.Nil(t, state.consumerEmptyISRCache)
	healthyWork := fixture.work()
	proofs, err := state.BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.Empty(t, proofs)
	proofs, err = state.BuildConsumerCertifiedReadmissionProofsContext(ctx, "node-1")
	require.NoError(t, err)
	require.Empty(t, proofs)
	require.Equal(t, healthyWork, fixture.work(), "healthy activated offsets partitions must not scan recovery evidence")
	require.Nil(t, state.consumerEmptyISRCache)
}

func TestConsumerEmptyISRReplayCacheReusesRejectedMovingCut(t *testing.T) {
	ctx := t.Context()
	fixture := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 5, 155}, 0, consumerEmptyISRHealthy)
	state := fixture.state
	fixture.delay.nanos.Store(int64(50 * time.Millisecond))
	records, _ := consumerEmptyISRRecords(t, 2, 6, false)
	p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
	require.NoError(t, err)
	failed := make(chan error, 1)
	go func() {
		_, err := state.buildConsumerEmptyISRReplay(ctx)
		failed <- err
	}()
	require.Eventually(t, func() bool { return fixture.delay.calls.Load() > 0 }, time.Second, time.Millisecond)
	// Advance the cut while the initial raw scan is still in flight. The
	// earlier transaction becomes visible only at the new committed boundary.
	require.NoError(t, p.ReplicaAppendWithMode(records[5:], true))
	require.NoError(t, p.ApplyReplicaHWM(6))
	state.mu.Lock()
	state.partitionMetadata[config.ConsumerOffsetsTopicName+"-2"].CommittedHWM = 6
	state.mu.Unlock()
	require.ErrorContains(t, <-failed, "authority changed")
	require.Nil(t, state.consumerEmptyISRReplay)
	require.NotNil(t, state.consumerEmptyISRCache)
	require.Empty(t, state.consumerEmptyISRCache.proof)
	require.Positive(t, state.consumerEmptyISRCache.reader.records)

	fixture.delay.nanos.Store(0)
	advanced, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), advanced.reader.records)
	require.False(t, advanced.reader.replayReused)
	visible, err := advanced.reader.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 2, 4, 2)
	require.NoError(t, err)
	require.Len(t, visible, 1)
	require.Equal(t, uint64(4), visible[0].Offset)

	state.consumerEmptyISRCache = nil
	cold, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, cold.proof.HistoryVectorDigest, advanced.proof.HistoryVectorDigest)
	require.Equal(t, cold.proof.ReplayDigest, advanced.proof.ReplayDigest)
}

func TestConsumerEmptyISRReplayCacheDoesNotSurviveDamagedRestart(t *testing.T) {
	for _, remove := range []bool{true, false} {
		t.Run(fmt.Sprintf("missing=%t", remove), func(t *testing.T) {
			fixture := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy)
			proofs, err := fixture.state.BuildEmptyISRRecoveryProofsContext(t.Context(), "node-1")
			require.NoError(t, err)
			require.NotEmpty(t, proofs)
			require.NotNil(t, fixture.state.consumerEmptyISRCache)
			fixture.damage(remove)
			require.Nil(t, fixture.state.consumerEmptyISRCache)
			proofs, err = fixture.state.BuildEmptyISRRecoveryProofsContext(t.Context(), "node-1")
			require.ErrorIs(t, err, disk.ErrConsumerHistoryProofUnavailable)
			require.Empty(t, proofs)
		})
	}
}

func TestConsumerEmptyISRReplayCacheRechecksEarlierTransactionVisibility(t *testing.T) {
	ctx := t.Context()
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 5, 155}, 0, consumerEmptyISRHealthy).state
	first, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	visible, err := first.reader.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 2, 4, 2)
	require.NoError(t, err)
	require.Empty(t, visible)
	state.consumerEmptyISRCache = first

	records, _ := consumerEmptyISRRecords(t, 2, 6, false)
	p, err := state.tm.GetTopic(config.ConsumerOffsetsTopicName).GetPartition(2)
	require.NoError(t, err)
	require.NoError(t, p.ReplicaAppendWithMode(records[5:], true))
	require.NoError(t, p.ApplyReplicaHWM(6))
	state.partitionMetadata[config.ConsumerOffsetsTopicName+"-2"].CommittedHWM = 6
	advanced, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, advanced.reader.suffix)
	require.Equal(t, int64(1), advanced.reader.records)
	visible, err = advanced.reader.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 2, 4, 2)
	require.NoError(t, err)
	require.Len(t, visible, 1)
	require.Equal(t, uint64(4), visible[0].Offset)
	state.consumerEmptyISRCache = nil
	cold, err := state.buildConsumerEmptyISRReplay(ctx)
	require.NoError(t, err)
	require.Equal(t, cold.proof.ReplayDigest, advanced.proof.ReplayDigest)
	require.Equal(t, cold.proof.HistoryVectorDigest, advanced.proof.HistoryVectorDigest)
}

func TestConsumerEmptyISRReplayCacheBudgetFallsBackToStreaming(t *testing.T) {
	state := consumerEmptyISRReplica(t, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy).state
	full, err := state.buildConsumerEmptyISRReplay(t.Context())
	require.NoError(t, err)
	input := full.reader.partitions[2]
	limited := &consumerEmptyISRReplayReader{
		ctx: t.Context(), started: time.Now(), cacheBytes: consumerEmptyISRCacheLimit - 1,
		partitions: []consumerEmptyISRReplayPartition{{partition: input.partition, generation: input.generation, visibility: input.visibility, end: input.end}},
	}
	require.NoError(t, limited.validatePartition(0, consumerEmptyISRReplayPartition{}))
	require.False(t, limited.partitions[0].cached)
	require.Equal(t, input.rawDigest, limited.partitions[0].rawDigest)
	require.LessOrEqual(t, limited.cacheBytes, consumerEmptyISRCacheLimit)
	before, err := full.reader.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 2, 4, 4)
	require.NoError(t, err)
	after, err := limited.ReadCommittedConsumerMetadata(config.ConsumerOffsetsTopicName, 0, 4, 4)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestConsumerEmptyISRReplayPacingLargeByteCount(t *testing.T) {
	require.Equal(t, 19*time.Minute+12*time.Second, replayWorkDuration(9<<30, 8<<20))
	require.Equal(t, 1500*time.Millisecond, replayWorkDuration(6000, 4000))
}

func consumerRecoveryActivationLog(t *testing.T, state *BrokerFSM) []byte {
	t.Helper()
	command, err := state.BuildConsumerEmptyISRActivation([]string{"node-1", "node-2", "node-3"})
	require.NoError(t, err)
	data, err := json.Marshal(command)
	require.NoError(t, err)
	return append([]byte("CONSUMER_EMPTY_ISR_ACTIVATE:"), data...)
}

func TestConsumerEmptyISRActivationAllowsDistinctAssignments(t *testing.T) {
	f, _ := consumerEmptyISRQuorumFixture(t)
	f.consumerEmptyISRActivated = false
	f.consumerHistoryActivated = true
	definition := f.topicState[config.ConsumerOffsetsTopicName]
	definition.Partitions = 2
	first := f.partitionMetadata[definition.Name+"-0"]
	second := *first
	second.Replicas = []string{"node-1", "node-2"}
	f.partitionMetadata[definition.Name+"-1"] = &second
	require.True(t, f.ConsumerEmptyISRActivationCoverage())
	activation := consumerRecoveryActivationLog(t, f)
	require.Nil(t, f.Apply(&raft.Log{Data: activation, Index: 1}))
	require.True(t, f.ConsumerEmptyISREnabled())
}

func TestConsumerEmptyISRActivationRejectsMixedAndSurvivesRestart(t *testing.T) {
	f, _ := consumerEmptyISRQuorumFixture(t)
	f.consumerEmptyISRActivated = false
	delete(f.topicState, "orders")
	f.consumerHistoryActivated = true
	for _, broker := range f.brokers {
		broker.LifecycleProtocol = BrokerProtocolVersionCurrent
		broker.Addr = broker.ID + ":9001"
	}
	activation := consumerRecoveryActivationLog(t, f)
	f.brokers["node-3"].RecoveryProtocol = EmptyISRRecoveryProtocolVersion
	require.Error(t, f.Apply(&raft.Log{Data: activation, Index: 1}).(error))
	require.False(t, f.ConsumerEmptyISREnabled())
	f.brokers["node-3"].RecoveryProtocol = ConsumerEmptyISRRecoveryProtocolVersion
	retired := *f.brokers["node-3"]
	retired.ID, retired.Status, retired.RecoveryProtocol = "retired", "inactive", EmptyISRRecoveryProtocolVersion
	f.brokers[retired.ID] = &retired
	require.Nil(t, f.Apply(&raft.Log{Data: activation, Index: 2}))
	require.True(t, f.ConsumerEmptyISREnabled())
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	var encoded bytes.Buffer
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: &encoded}))
	var header struct{ Version int }
	require.NoError(t, json.Unmarshal(encoded.Bytes(), &header))
	require.Equal(t, SnapshotVersionConsumerEmptyISR, header.Version)
	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(encoded.Bytes()))))
	require.True(t, restored.ConsumerEmptyISREnabled())
	require.Equal(t, uint64(2), restored.consumerEmptyISRRevision)
	oldRegistration := f.brokers["node-3"]
	oldRegistration.RecoveryProtocol = EmptyISRRecoveryProtocolVersion
	payload, err := json.Marshal(oldRegistration)
	require.NoError(t, err)
	require.ErrorContains(t, restored.Apply(&raft.Log{Data: append([]byte("REGISTER:"), payload...), Index: 3}).(error), "consumer_empty_isr")
}

func catchUpConsumerEmptyISRReplica(t *testing.T, states []*BrokerFSM, partition, receiverIndex int) {
	t.Helper()
	proof := consumerEmptyISRReplicaReadmission(t, states, partition, receiverIndex)
	_, err := states[0].ValidateISRCatchupProof(proof)
	require.ErrorIs(t, err, ErrConsumerCertifiedReadmissionRequired)
	proofs := certifiedConsumerReadmissionTestProofs(t, states, partition, receiverIndex)
	command, ready, err := states[0].BuildConsumerCertifiedReadmission(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	data, err := json.Marshal(command)
	require.NoError(t, err)
	for _, state := range states {
		require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("ISR_CONSUMER_READMIT:"), data...)}))
	}
}

func certifiedConsumerReadmissionTestProofs(t *testing.T, states []*BrokerFSM, partition, receiverIndex int) []ISRCatchupProof {
	t.Helper()
	meta := states[0].GetPartitionMetadata(fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition))
	var proofs []ISRCatchupProof
	for i, state := range states {
		broker := fmt.Sprintf("node-%d", i+1)
		if i != receiverIndex && broker != meta.Leader {
			continue
		}
		batch, err := state.BuildConsumerCertifiedReadmissionProofsContext(context.Background(), broker)
		require.NoError(t, err)
		for _, proof := range batch {
			if proof.Partition == partition {
				require.Eventually(t, func() bool { return state.ConsumerEmptyISRProofStillLocal(proof) }, time.Second, time.Millisecond)
				proofs = append(proofs, proof)
			}
		}
	}
	require.Len(t, proofs, 2)
	return proofs
}

func TestEmptyISRConsumerHistoryReadmissionRejectsMissingReplayRecord(t *testing.T) {
	ctx := context.Background()
	ends := []uint64{0, 0, 45, 155}
	states := []*BrokerFSM{
		consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy).state,
		consumerEmptyISRReplica(t, 1, ends, 0, consumerEmptyISROmitLatest).state,
		consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISRHealthy).state,
	}
	a, err := states[0].BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	b, err := states[2].BuildEmptyISRRecoveryProofsContext(ctx, "node-3")
	require.NoError(t, err)
	command, ready, err := states[0].BuildISREmptyRecoveryCommand([]ISRCatchupProof{a[0], b[0]})
	require.NoError(t, err)
	require.True(t, ready)
	for _, state := range states {
		require.Nil(t, applyEmptyISRRecovery(t, state, command))
	}
	ordinary := consumerEmptyISRReplicaReadmission(t, states, 2, 1)
	_, err = states[0].ValidateISRCatchupProof(ordinary)
	require.ErrorIs(t, err, ErrConsumerCertifiedReadmissionRequired)
	proofs := certifiedConsumerReadmissionTestProofs(t, states, 2, 1)
	require.Equal(t, proofs[0].ConsumerHistory.HistoryVectorDigest, proofs[1].ConsumerHistory.HistoryVectorDigest)
	require.NotEqual(t, proofs[0].ConsumerHistory.ReplayDigest, proofs[1].ConsumerHistory.ReplayDigest)
	_, ready, err = states[0].BuildConsumerCertifiedReadmission(proofs)
	require.ErrorContains(t, err, "conflicting replay")
	require.False(t, ready)
	data, err := json.Marshal(ConsumerCertifiedReadmission{Source: proofs[0], Receiver: proofs[1]})
	require.NoError(t, err)
	require.Error(t, states[0].Apply(&raft.Log{Data: append([]byte("ISR_CONSUMER_READMIT:"), data...)}).(error))
	require.NotContains(t, states[0].GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR, "node-2")
	require.Equal(t, uint64(45), states[0].GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").CommittedHWM)
}

func TestConsumerEmptyISRDisabledStillAllowsCertifiedReadmission(t *testing.T) {
	ctx := context.Background()
	ends := []uint64{0, 0, 45, 155}
	states := []*BrokerFSM{
		consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy).state,
		consumerEmptyISRReplica(t, 1, ends, 7, consumerEmptyISRHealthy).state,
		consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISRHealthy).state,
	}
	a, err := states[0].BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.NoError(t, err)
	b, err := states[2].BuildEmptyISRRecoveryProofsContext(ctx, "node-3")
	require.NoError(t, err)
	command, ready, err := states[0].BuildISREmptyRecoveryCommand([]ISRCatchupProof{a[0], b[0]})
	require.NoError(t, err)
	require.True(t, ready)
	for _, state := range states {
		require.Nil(t, applyEmptyISRRecovery(t, state, command))
		state.SetConsumerEmptyISRProofEnabled(false)
	}
	catchUpConsumerEmptyISRReplica(t, states, 2, 1)
	for _, state := range states {
		require.Len(t, state.GetPartitionMetadata(config.ConsumerOffsetsTopicName+"-2").ISR, 3)
	}
	proofs, err := states[0].BuildEmptyISRRecoveryProofsContext(ctx, "node-1")
	require.ErrorIs(t, err, errConsumerEmptyISRDisabled)
	require.Empty(t, proofs)
}

// ConsumerEmptyISRRaftTestFixtures supplies the same independent physical
// fixture to the external-package test of the actual ISR manager and Raft.
func ConsumerEmptyISRRaftTestFixtures(t *testing.T) ([]*BrokerFSM, func(int), func(int, int) ISRCatchupProof, func() uint64) {
	t.Helper()
	ends := []uint64{0, 0, 45, 155}
	if os.Getenv("RUN_CONSUMER_EMPTY_ISR_INCIDENT_SCALE") == "1" {
		ends = []uint64{0, 0, 45608, 155916}
	}
	fixtures := []consumerEmptyISRFixture{
		consumerEmptyISRReplica(t, 0, ends, 0, consumerEmptyISRHealthy),
		consumerEmptyISRReplica(t, 1, ends, 7, consumerEmptyISRHealthy),
		consumerEmptyISRReplica(t, 2, ends, 0, consumerEmptyISRHealthy),
	}
	states := make([]*BrokerFSM, len(fixtures))
	for i, fixture := range fixtures {
		states[i] = fixture.state
		fixture.delay.nanos.Store(int64(20 * time.Millisecond))
	}
	return states, func(i int) { fixtures[i].restart() }, func(partition, receiver int) ISRCatchupProof {
			return consumerEmptyISRReplicaReadmission(t, states, partition, receiver)
		}, func() uint64 {
			var calls uint64
			for _, fixture := range fixtures {
				calls += fixture.delay.calls.Load()
			}
			return calls
		}
}

func consumerEmptyISRReplicaReadmission(t *testing.T, states []*BrokerFSM, partition, receiverIndex int) ISRCatchupProof {
	t.Helper()
	ctx := context.Background()
	name := config.ConsumerOffsetsTopicName
	receiver := states[receiverIndex]
	broker := fmt.Sprintf("node-%d", receiverIndex+1)
	local, err := receiver.tm.GetTopic(name).GetPartition(partition)
	require.NoError(t, err)
	var transferredBytes uint64
	for attempts := 0; ; attempts++ {
		require.Less(t, attempts, 20)
		request, ok, err := receiver.BuildReplicaCatchupRequestContext(ctx, broker, name, partition)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, BootstrapRecoveryProtocolVersion, request.RecoveryProtocol)
		var source *BrokerFSM
		for i, state := range states {
			if request.SourceBroker == fmt.Sprintf("node-%d", i+1) {
				source = state
			}
		}
		require.NotNil(t, source)
		batch, err := source.FetchReplicaCatchupContext(ctx, request)
		require.NoError(t, err)
		require.NoError(t, ValidateReplicaRecoveryMode(batch))
		require.NoError(t, ValidateReplicaCatchupBatchDigest(batch))
		require.NoError(t, ValidateReplicaRequestChallenge(local, request))
		if batch.EndOffset > batch.StartOffset {
			if batch.Compacted {
				require.NoError(t, local.ReplicaAppendCompactedRangeWithHistory(batch.Messages, batch.EndOffset, batch.HistoryGaps))
			} else {
				require.NoError(t, local.ReplicaAppendWithMode(batch.Messages, true))
			}
			for _, m := range batch.Messages {
				transferredBytes += uint64(len(m.Key) + len(m.Payload))
			}
			transferredBytes += uint64(len(batch.HistoryGaps)) * 40
		}
		if !batch.Verified {
			continue
		}
		require.NoError(t, local.ApplyReplicaHWMChecked(ctx, request.LocalWitness, batch.CommittedHWM))
		local.FlushDisk()
		witness, err := local.CompleteReplicaCatchupVerification(ctx, request.LocalWitness, batch.Leader, batch.LeaderEpoch, batch.LifecycleEpoch, batch.CommittedHWM, 0)
		require.NoError(t, err)
		require.NoError(t, receiver.MarkReplicaCatchupVerifiedContext(ctx, request, witness))
		proof, ok, err := receiver.BuildISRCatchupProofContext(ctx, broker, name, partition)
		require.NoError(t, err)
		require.True(t, ok)
		t.Logf("partition=%d verified catch-up attempts=%d logical_transfer_bytes=%d", partition, attempts+1, transferredBytes)
		return proof
	}
}

func TestConsumerEmptyISRRejectsDamagedWarmEvidence(t *testing.T) {
	for _, fault := range []string{"missing", "corrupt", "rehashed"} {
		t.Run(fault, func(t *testing.T) {
			directory := t.TempDir()
			fixture := consumerEmptyISRReplicaAt(t, directory, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy, nil)
			state := fixture.state
			first, err := state.BuildEmptyISRRecoveryProofsContext(t.Context(), "node-1")
			require.NoError(t, err)
			require.NotEmpty(t, first)
			require.True(t, state.ConsumerEmptyISRProofStillLocal(first[0]))
			var files []string
			require.NoError(t, filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if !entry.IsDir() && strings.HasSuffix(path, ".history") {
					files = append(files, path)
				}
				return nil
			}))
			require.NotEmpty(t, files)
			if fault == "missing" {
				require.NoError(t, os.Remove(files[0]))
			} else {
				data, err := os.ReadFile(files[0])
				require.NoError(t, err)
				if fault == "rehashed" {
					body := data[:len(data)-sha256.Size]
					body[len(body)-1] ^= 1
					sum := sha256.Sum256(body)
					copy(data[len(body):], sum[:])
				} else {
					data[len(data)-1] ^= 1
				}
				require.NoError(t, os.WriteFile(files[0], data, 0o600))
			}
			if fault == "corrupt" {
				require.False(t, state.ConsumerEmptyISRProofStillLocal(first[0]))
			}
			next, err := state.BuildEmptyISRRecoveryProofsContext(t.Context(), "node-1")
			require.ErrorIs(t, err, disk.ErrConsumerHistoryProofUnavailable)
			require.Empty(t, next)
			require.False(t, state.ConsumerEmptyISRProofStillLocal(first[0]))
			require.False(t, state.ConsumerEmptyISRProofStillLocalFast(first[0]))
			require.Empty(t, state.GetPartitionMetadata(consumerOffsets+"-2").ISR)
		})
	}
}
