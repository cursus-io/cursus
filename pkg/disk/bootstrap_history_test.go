package disk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func bootstrapHistoryFence(end uint64) BootstrapFence {
	fence := bootstrapTestFence(0, end)
	fence.Topic = config.ConsumerOffsetsTopicName
	return fence
}

func TestBootstrapConsumerHistoryPreservesProofAcrossInstallAndRestart(t *testing.T) {
	ctx := context.Background()
	const name = config.ConsumerOffsetsTopicName
	for _, interrupted := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "interrupted"}[interrupted], func(t *testing.T) {
			raw, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), name, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, raw.Close()) }()
			records := make([]types.DiskMessage, 6)
			for i := range records {
				records[i] = types.DiskMessage{Topic: name, Offset: uint64(i), Payload: "original history"}
			}
			require.NoError(t, raw.WriteBatchSync(records))
			want, _, err := raw.ConsumerHistoryPrefixDigest(ctx, 0, 5)
			require.NoError(t, err)
			gap := func(i int) ConsumerHistoryGap {
				t.Helper()
				sum, err := historyRecordDigest(records[i])
				require.NoError(t, err)
				return ConsumerHistoryGap{Offset: uint64(i), Digest: hex.EncodeToString(sum[:])}
			}
			source, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), name, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, source.Close()) }()
			require.NoError(t, source.WriteCompactedReplicaRangeWithHistory(0, 3, records[1:2], []ConsumerHistoryGap{gap(0), gap(2)}))
			require.NoError(t, source.WriteCompactedReplicaRangeWithHistory(3, 6, records[4:5], []ConsumerHistoryGap{gap(3), gap(5)}))
			old, err := source.ExportBootstrap(0, 5, bootstrapHistoryFence(5), nil)
			require.NoError(t, err)
			require.Len(t, old.Manifest().Files, 2)
			require.NoError(t, old.Close())

			export, err := source.ExportBootstrapWithHistoryOwnedContext(ctx, 0, 5, bootstrapHistoryFence(5), nil)
			require.NoError(t, err)
			defer func() { require.NoError(t, export.Close()) }()
			require.Len(t, export.Manifest().Files, 3)
			require.Equal(t, BootstrapHistoryFileID, export.Manifest().Files[2].ID)
			require.Equal(t, uint64(historyDigestFileOverhead+3*historyDigestEntrySize), export.FullWork().HistoryWriteBytes)

			cfg := consumerHistoryDiskConfig(t, t.TempDir())
			target, err := NewDiskHandler(cfg, name, 0)
			require.NoError(t, err)
			receiver := bootstrapTestReceive(t, target, export)
			require.NoError(t, receiver.PrepareContext(ctx))
			if interrupted {
				bootstrapAfterReplace = func(id string) error {
					if id == BootstrapHistoryFileID {
						return errors.New("interrupted evidence install")
					}
					return nil
				}
				err = receiver.Install()
				bootstrapAfterReplace = nil
				require.ErrorContains(t, err, "interrupted evidence install")
			} else {
				require.NoError(t, receiver.Install())
				require.NoError(t, target.CompleteBootstrap(export.Manifest().TransferID))
			}
			require.NoError(t, target.Close())
			target, err = NewDiskHandler(cfg, name, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, target.Close()) }()
			require.NoError(t, target.CompleteBootstrap(export.Manifest().TransferID))
			proof, _, err := target.ConsumerHistoryPrefixDigest(ctx, 0, 5)
			require.NoError(t, err)
			require.Equal(t, want, proof)
			require.Equal(t, uint64(5), target.GetAbsoluteOffset())
			entries, err := readHistoryDigests(historyDigestPath(target.GetSegmentPath(0), export.Manifest().Files[0].Size))
			require.NoError(t, err)
			require.Len(t, entries, 3)
			require.Equal(t, []uint64{0, 2, 3}, []uint64{entries[0].offset, entries[1].offset, entries[2].offset})
		})
	}
}

func TestBootstrapConsumerHistoryLegacyGapsStayUnproven(t *testing.T) {
	ctx := context.Background()
	const name = config.ConsumerOffsetsTopicName
	source, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), name, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	require.NoError(t, source.WriteCompactedReplicaRange(0, 2, nil))
	export, err := source.ExportBootstrapWithHistoryOwnedContext(ctx, 0, 2, bootstrapHistoryFence(2), nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, export.Close()) }()
	require.True(t, export.Manifest().Compacted)
	require.Len(t, export.Manifest().Files, 2)

	target, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), name, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, target.Close()) }()
	receiver := bootstrapTestReceive(t, target, export)
	require.NoError(t, receiver.Install())
	require.NoError(t, target.CompleteBootstrap(export.Manifest().TransferID))
	_, _, err = target.ConsumerHistoryPrefixDigest(ctx, 0, 2)
	require.ErrorIs(t, err, ErrConsumerHistoryProofUnavailable)
}

func TestBootstrapConsumerHistoryRejectsInvalidCompactionEvidence(t *testing.T) {
	const name = config.ConsumerOffsetsTopicName
	records := bootstrapEncodedRecords(t, types.DiskMessage{Topic: name, Offset: 1, Payload: "retained"})
	descriptor := func(data []byte) BootstrapFile {
		sum := sha256.Sum256(data)
		return BootstrapFile{ID: BootstrapHistoryFileID, Role: "consumer-history-evidence", Size: int64(len(data)), SHA256: hex.EncodeToString(sum[:])}
	}
	for _, variant := range []string{"overlap", "outside", "duplicate", "checksum"} {
		t.Run(variant, func(t *testing.T) {
			m := bootstrapIncomingManifest(t, records)
			m.Fence = bootstrapHistoryFence(2)
			m.Compacted = true
			entries := []historyDigest{{offset: 0}}
			switch variant {
			case "overlap":
				entries[0].offset = 1
			case "outside":
				entries[0].offset = 2
			case "duplicate":
				entries = append(entries, entries[0])
			}
			data := encodeHistoryDigests(entries)
			if variant == "checksum" {
				data[len(data)-1] ^= 1
			}
			m.Files = append(m.Files, descriptor(data))
			target, err := NewDiskHandler(consumerHistoryDiskConfig(t, t.TempDir()), name, 0)
			require.NoError(t, err)
			defer func() { require.NoError(t, target.Close()) }()
			require.NoError(t, target.WriteBatchSync([]types.DiskMessage{{Topic: name, Offset: 0, Payload: "existing"}}))
			receiver, err := target.StageBootstrap(m)
			require.NoError(t, err)
			defer func() { require.NoError(t, receiver.Abort()) }()
			require.NoError(t, receiver.WriteChunk("records", 0, records))
			require.NoError(t, receiver.WriteChunk(BootstrapHistoryFileID, 0, data))
			require.Error(t, receiver.Install())
			require.NoFileExists(t, bootstrapPendingPath(target.BaseName))
			require.Equal(t, uint64(1), target.GetAbsoluteOffset())
		})
	}
}
