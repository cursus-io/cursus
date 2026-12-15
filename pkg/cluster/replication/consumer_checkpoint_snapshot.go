package replication

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/pkg/types"
)

// StageConsumerCheckpointFromLogs certifies an offline copy of a broker's
// complete offsets history at its Raft snapshot cut. The snapshot is read-only;
// DiskHandler may recover the copied log directory while opening it. The
// output must be installed on a stopped broker before compaction is enabled.
func StageConsumerCheckpointFromLogs(ctx context.Context, snapshotDir, logDir, outputDir string) (StagedConsumerProofSnapshot, error) {
	return stageConsumerCheckpointFromLogs(ctx, snapshotDir, logDir, outputDir, config.DefaultConfig())
}

func stageConsumerCheckpointFromLogs(ctx context.Context, snapshotDir, logDir, outputDir string, cfg *config.Config) (StagedConsumerProofSnapshot, error) {
	snapshot, err := readConsumerProofSnapshot(snapshotDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	if snapshot.recovery != nil && snapshot.recovery.KnownComplete {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("snapshot already has complete consumer recovery evidence")
	}
	var state struct {
		TopicState        map[string]*topic.Definition
		PartitionMetadata map[string]*fsm.PartitionMetadata
		GroupState        map[string]*coordinator.GroupStateSnapshot
		TransactionState  map[string]*transaction.Snapshot
	}
	for _, field := range []struct {
		name string
		into any
	}{
		{"topicState", &state.TopicState},
		{"partitionMetadata", &state.PartitionMetadata},
		{"groupState", &state.GroupState},
		{"transactionState", &state.TransactionState},
	} {
		if raw := snapshot.fields[field.name]; len(raw) != 0 {
			if err := json.Unmarshal(raw, field.into); err != nil {
				return StagedConsumerProofSnapshot{}, fmt.Errorf("decode snapshot %s: %w", field.name, err)
			}
		}
	}
	definition := state.TopicState[config.ConsumerOffsetsTopicName]
	if definition == nil || definition.Partitions <= 0 {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("snapshot lacks offsets topology")
	}
	logDir, err = filepath.Abs(logDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	logDir, err = filepath.EvalSymlinks(logDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	cfg.LogDir = logDir
	cfg.EnabledDistribution = true
	manager := transaction.NewManager()
	if err := manager.ImportState(state.TransactionState); err != nil {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("restore checkpoint transaction decisions: %w", err)
	}
	partitions := make([]*topic.Partition, definition.Partitions)
	handlers := make([]*disk.DiskHandler, definition.Partitions)
	defer func() {
		for _, p := range partitions {
			if p != nil {
				p.Close()
			}
		}
		for _, handler := range handlers {
			if handler != nil {
				_ = handler.Close()
			}
		}
	}()
	ends := make([]uint64, definition.Partitions)
	for i := range partitions {
		metadata := state.PartitionMetadata[fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, i)]
		if metadata == nil || !metadata.CommittedHWMKnown || metadata.LifecycleEpoch != definition.LifecycleEpoch || metadata.PartitionCount != definition.Partitions {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("offsets partition %d has no matching committed snapshot cut", i)
		}
		ends[i] = metadata.CommittedHWM
		handlers[i], err = disk.NewDiskHandler(cfg, config.ConsumerOffsetsTopicName, i)
		if err != nil {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("open copied offsets partition %d: %w", i, err)
		}
		partitions[i] = topic.NewPartition(i, config.ConsumerOffsetsTopicName, handlers[i], nil, cfg)
		partitions[i].SetTransactionDecisionResolver(manager)
		if partitions[i].BootstrapPending() || partitions[i].SnapshotRecoveryPending() || partitions[i].RecoveryError() != nil {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("copied offsets partition %d is not recovered", i)
		}
		if !partitions[i].HWMKnown() || partitions[i].GetHWM() < ends[i] {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("copied offsets partition %d is below snapshot HWM", i)
		}
	}
	var checkpoint *coordinator.ConsumerRecoveryEnvelope
	err = withCheckpointViews(ctx, partitions, ends, func(reader *offlineCheckpointReader) error {
		var buildErr error
		checkpoint, buildErr = coordinator.BuildLegacyRecoveryCheckpoint(ctx, state.GroupState, snapshot.recovery, state.TransactionState, reader)
		return buildErr
	})
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	if checkpoint == nil {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("checkpoint generation returned no evidence")
	}
	// The legacy startup path materializes committed metadata over the Raft
	// snapshot. Persist that same state beside the checkpoint so a restored
	// broker does not revert to the pre-replay group state.
	snapshot.fields["groupState"], err = json.Marshal(checkpoint.RaftCompatibilityState)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	snapshot.fields["consumerRecovery"], err = json.Marshal(checkpoint)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	data, err := json.Marshal(snapshot.fields)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	meta := snapshot.meta
	meta.Size = int64(len(data))
	meta.CRC = snapshotChecksum(data)
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	outputDir, err = filepath.Abs(outputDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(outputDir))
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	outputDir = filepath.Join(parent, filepath.Base(outputDir))
	for _, input := range []string{snapshot.dir, logDir} {
		rel, relErr := filepath.Rel(input, outputDir)
		if relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("checkpoint output must be outside snapshot and log directories")
		}
	}
	if err := os.Mkdir(outputDir, 0o700); err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	staged := filepath.Join(outputDir, meta.ID)
	if err := writeStagedConsumerProof(staged, data, metaBytes); err != nil {
		_ = os.Remove(outputDir)
		return StagedConsumerProofSnapshot{}, err
	}
	return StagedConsumerProofSnapshot{Snapshot: staged, Index: meta.Index, Term: meta.Term}, nil
}

type offlineCheckpointReader struct {
	ctx   context.Context
	views []*topic.PartitionReadView
	ends  []uint64
}

func withCheckpointViews(ctx context.Context, partitions []*topic.Partition, ends []uint64, fn func(*offlineCheckpointReader) error) error {
	reader := &offlineCheckpointReader{ctx: ctx, views: make([]*topic.PartitionReadView, len(partitions)), ends: ends}
	var visit func(int) error
	visit = func(i int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i == len(partitions) {
			return fn(reader)
		}
		return partitions[i].WithReadView(func(view *topic.PartitionReadView) error {
			if view.CommittedEnd() < ends[i] || view.FirstOffset() != 0 || view.LastStableOffset() < ends[i] {
				return fmt.Errorf("offsets partition %d lacks a stable complete prefix at snapshot HWM", i)
			}
			reader.views[i] = view
			return visit(i + 1)
		})
	}
	return visit(0)
}

func (r *offlineCheckpointReader) ExistingPartitionCount(string) (int, error) {
	return len(r.views), r.ctx.Err()
}
func (r *offlineCheckpointReader) EarliestTopicOffset(_ string, p int) (uint64, error) {
	return r.views[p].FirstOffset(), r.ctx.Err()
}
func (r *offlineCheckpointReader) EndTopicOffset(_ string, p int) (uint64, error) {
	return r.ends[p], r.ctx.Err()
}
func (r *offlineCheckpointReader) ReadCommittedConsumerMetadata(_ string, p int, offset uint64, max int) ([]types.Message, error) {
	return r.views[p].ReadCommittedMetadataThrough(offset, r.ends[p], max)
}
func (r *offlineCheckpointReader) ValidateFullCommittedCoverage() error {
	for p, view := range r.views {
		if view == nil || view.FirstOffset() != 0 || view.CommittedEnd() < r.ends[p] {
			return fmt.Errorf("offsets partition %d lacks complete coverage", p)
		}
		for next := uint64(0); next < r.ends[p]; {
			if err := r.ctx.Err(); err != nil {
				return err
			}
			messages, _, err := view.ReadMessagesBounded(next, 1024, 1<<20, true)
			if err != nil || len(messages) == 0 {
				return fmt.Errorf("offsets partition %d physical history missing at %d: %w", p, next, err)
			}
			for _, message := range messages {
				if next == r.ends[p] {
					break
				}
				if message.Offset != next {
					return fmt.Errorf("offsets partition %d physical gap at %d", p, next)
				}
				next++
			}
		}
	}
	return nil
}

var _ coordinator.ConsumerMetadataFullCoverageReader = (*offlineCheckpointReader)(nil)
