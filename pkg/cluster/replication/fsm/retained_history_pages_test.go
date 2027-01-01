package fsm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"github.com/stretchr/testify/require"
)

func TestRetainedRecoveryCarriesHistoryAcrossCompactedPages(t *testing.T) {
	ctx := context.Background()
	const name = config.ConsumerOffsetsTopicName
	f, _ := indexedRecoveryFSM(t, nil)
	retainedRecoveryCapabilities(f)
	require.NoError(t, f.tm.CreateTopic(name, 1, false, false))
	sourceTopic := f.tm.GetTopic(name)
	source, err := sourceTopic.GetPartition(0)
	require.NoError(t, err)
	t.Cleanup(source.Close)
	definition := sourceTopic.Definition()
	f.topicState[name] = &definition
	meta := *f.partitionMetadata["orders-0"]
	meta.LifecycleEpoch, meta.CommittedHWM = definition.LifecycleEpoch, 8
	f.partitionMetadata[name+"-0"] = &meta

	cfg := config.DefaultConfig()
	cfg.LogDir, cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = t.TempDir(), 1, 0.1
	dm := disk.NewDiskManager(cfg)
	t.Cleanup(dm.CloseAllHandlers)
	tm := topic.NewTopicManager(cfg, dm, nil)
	require.NoError(t, tm.CreateTopic(name, 1, false, false))
	receiver, err := tm.GetTopic(name).GetPartition(0)
	require.NoError(t, err)
	t.Cleanup(receiver.Close)

	records := make([]types.Message, meta.CommittedHWM)
	hashAt := func(offset uint64) disk.ConsumerHistoryGap {
		t.Helper()
		data, err := util.SerializeDiskMessage(types.DiskMessage{Topic: name, Offset: offset, Payload: records[offset].Payload})
		require.NoError(t, err)
		sum := sha256.Sum256(data)
		return disk.ConsumerHistoryGap{Offset: offset, Digest: hex.EncodeToString(sum[:])}
	}
	for i := range records {
		records[i] = types.Message{Offset: uint64(i), Payload: fmt.Sprintf("original-%d", i)}
	}
	require.NoError(t, source.ReplicaAppendWithMode(records[:2], true))
	require.NoError(t, source.ReplicaAppendCompactedRangeWithHistory(
		[]types.Message{records[3], records[5], records[7]}, 8,
		[]disk.ConsumerHistoryGap{hashAt(2), hashAt(4), hashAt(6)},
	))
	require.NoError(t, source.ApplyReplicaHWM(8))
	require.NoError(t, receiver.ReplicaAppendCompactedRangeWithHistory(
		records[1:2], 2, []disk.ConsumerHistoryGap{hashAt(0)},
	))

	r := ReplicaCatchupRequest{
		Topic: name, BrokerID: "node-2", SourceBroker: "node-1", Leader: meta.Leader,
		LeaderEpoch: meta.LeaderEpoch, LifecycleEpoch: meta.LifecycleEpoch,
		NextOffset: 2, CommittedHWM: 8, MaxRecords: 1,
		RecoveryProtocol: BootstrapRecoveryProtocolVersion,
	}
	for i, want := range [][]disk.ConsumerHistoryGap{{hashAt(2), hashAt(4)}, {hashAt(6)}, nil, nil} {
		physical, err := receiver.ReplicaRetainedPrefixContext(ctx, 0, r.NextOffset)
		require.NoError(t, err)
		r.RetainedPrefix = &physical.Proof
		donorPhysical, err := source.ReplicaRetainedPrefixContext(ctx, 0, r.NextOffset)
		require.NoError(t, err)
		require.NotEqual(t, donorPhysical.Proof.Digest, physical.Proof.Digest)

		var batch ReplicaCatchupBatch
		fetch := func() {
			t.Helper()
			require.Eventually(t, func() bool {
				batch, err = f.FetchReplicaCatchupContext(ctx, r)
				return !errors.Is(err, disk.ErrContentPublicationBusy)
			}, 5*time.Second, time.Millisecond)
			require.NoError(t, err)
		}
		if i == 0 {
			fetch()
			require.ErrorIs(t, ValidateReplicaRecoveryMode(batch), ErrReplicaBootstrapRequired)
		}
		r.RetainedPrefix.HistoryDigest, _, err = receiver.ReplicaConsumerHistoryDigest(ctx, 0, r.NextOffset)
		require.NoError(t, err)
		fetch()
		require.NoError(t, ValidateReplicaRecoveryMode(batch))
		require.NoError(t, ValidateReplicaCatchupBatchDigest(batch))
		require.Equal(t, want, batch.HistoryGaps)
		if batch.EndOffset > r.NextOffset {
			require.NoError(t, receiver.ReplicaAppendCompactedRangeWithHistory(batch.Messages, batch.EndOffset, batch.HistoryGaps))
			require.NoError(t, AdvanceReplicaCatchupRequest(&r, batch))
		} else {
			require.True(t, batch.Verified)
			require.Equal(t, meta.CommittedHWM, batch.EndOffset)
		}
	}
}
