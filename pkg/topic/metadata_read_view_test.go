package topic

import (
	"errors"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestMetadataReadViewFreezesTransactionMarkerBoundary(t *testing.T) {
	storage := &visibilityBenchmarkStorage{messages: []types.Message{
		{Offset: 0, Payload: "transaction", TransactionalID: "tx", Epoch: 1, TransactionState: types.TransactionStateOpen},
		{Offset: 1, Payload: "independent"},
		{Offset: 2, TransactionalID: "tx", Epoch: 1, TransactionMarker: types.TransactionMarkerCommit},
	}}
	p := NewPartition(0, "orders", storage, nil, config.DefaultConfig())
	t.Cleanup(p.Close)
	for _, message := range storage.messages {
		p.indexTransactionMessage(message)
	}
	p.SetHWM(3)
	require.NoError(t, p.WithReadView(func(v *PartitionReadView) error {
		records, err := v.ReadCommittedMetadataThrough(0, 2, 10)
		require.NoError(t, err)
		require.Len(t, records, 1)
		require.Equal(t, "independent", records[0].Payload)
		records, err = v.ReadCommittedMetadata(0, 10)
		require.NoError(t, err)
		require.Len(t, records, 2)
		return nil
	}))
}

func TestBootstrapMetadataViewReadsBeyondUnresolvedTransaction(t *testing.T) {
	d, cfg := bootstrapPartitionDisk(t, 0)
	p := NewPartition(0, "orders", d, nil, cfg)
	t.Cleanup(p.Close)
	receiver := partitionTransfer(t, d, 0, 4, []types.DiskMessage{
		{Topic: "orders", Offset: 0, TransactionalID: "open", Epoch: 1, TransactionState: types.TransactionStateOpen, Payload: "unresolved"},
		{Topic: "orders", Offset: 2, Payload: "independent"},
	})
	s, err := p.BeginBootstrapSession()
	require.NoError(t, err)
	defer s.Close()
	require.False(t, s.Prepared())
	require.Error(t, s.WithPreparedReadView(func(*PartitionReadView) error { t.Fatal("unprepared callback"); return nil }))
	require.NoError(t, s.Install(receiver, nil))
	sentinel := errors.New("retry rebuild")
	var escaped *PartitionReadView
	require.ErrorIs(t, s.Complete(func(v *PartitionReadView, _ []byte) error {
		escaped = v
		records, err := v.ReadCommittedMetadata(0, 10)
		require.NoError(t, err)
		require.Len(t, records, 1)
		require.Equal(t, "independent", records[0].Payload)
		records, err = v.ReadCommittedMetadataThrough(0, 2, 10)
		require.NoError(t, err)
		require.Empty(t, records)
		_, err = v.ReadCommittedMetadataThrough(0, 5, 10)
		require.Error(t, err)
		return sentinel
	}), sentinel)
	require.True(t, p.BootstrapPending())
	_, err = escaped.ReadCommittedMetadata(0, 10)
	require.Error(t, err)
	require.NoError(t, s.Complete(nil))
	require.False(t, s.Prepared())
	require.Error(t, s.WithPreparedReadView(func(*PartitionReadView) error { return nil }))
}

func TestPreparedBootstrapReadViewUsesRetainedMetadata(t *testing.T) {
	d, cfg := bootstrapPartitionDisk(t, 0)
	p := NewPartition(0, "orders", d, nil, cfg)
	t.Cleanup(p.Close)
	receiver := partitionTransfer(t, d, 0, 3, []types.DiskMessage{{Topic: "orders", Offset: 1, Payload: "retained"}})
	s, err := p.BeginBootstrapSession()
	require.NoError(t, err)
	require.NoError(t, s.Install(receiver, nil))
	// Model the durable prepared state after manifest removal but before a failed
	// directory sync returns. Catalog lookup is impossible in this state.
	require.NoError(t, s.disk.CompleteBootstrap(s.metadata.TransferID))
	s.prepared = true
	p.bootstrapPrepared = true
	require.True(t, s.Prepared())
	_, err = s.disk.PendingBootstrapCatalog()
	require.Error(t, err)
	sentinel := errors.New("callback failed")
	var escaped *PartitionReadView
	require.ErrorIs(t, s.WithPreparedReadView(func(v *PartitionReadView) error {
		escaped = v
		records, err := v.ReadCommittedMetadata(0, 10)
		require.NoError(t, err)
		require.Len(t, records, 1)
		return sentinel
	}), sentinel)
	require.True(t, p.BootstrapPending())
	_, err = escaped.ReadCommittedMetadata(0, 10)
	require.Error(t, err)
	p.bootstrapDefinitionKnown = true
	p.bootstrapLifecycle = 999
	require.False(t, s.Prepared())
	require.Error(t, s.WithPreparedReadView(func(*PartitionReadView) error { return nil }))
	p.bootstrapLifecycle = s.metadata.Fence.LifecycleEpoch
	s.Close()
	require.False(t, s.Prepared())
	require.Error(t, s.WithPreparedReadView(func(*PartitionReadView) error { return nil }))
	s, err = p.BeginBootstrapSession()
	require.NoError(t, err)
	defer s.Close()
	require.True(t, s.Prepared())
	require.NoError(t, s.WithPreparedReadView(func(v *PartitionReadView) error { _, err := v.ReadCommittedMetadata(0, 1); return err }))
	require.NoError(t, s.Complete(nil))
}

func TestCommittedMetadataPageBoundsInvisibleTransactionRun(t *testing.T) {
	messages := make([]types.Message, 0, 258)
	for offset := uint64(0); offset < 256; offset++ {
		messages = append(messages, types.Message{Offset: offset, Payload: "aborted", TransactionalID: "tx", Epoch: 1, TransactionState: types.TransactionStateOpen})
	}
	messages = append(messages, types.Message{Offset: 256, TransactionalID: "tx", Epoch: 1, TransactionMarker: types.TransactionMarkerAbort})
	messages = append(messages, types.Message{Offset: 257, Payload: "visible"})
	storage := &visibilityBenchmarkStorage{messages: messages}
	p := NewPartition(0, "orders", storage, nil, config.DefaultConfig())
	t.Cleanup(p.Close)
	for _, message := range messages {
		p.indexTransactionMessage(message)
	}
	p.SetHWM(258)

	cursor := uint64(0)
	totalScanned := 0
	for page := 0; page < 3; page++ {
		require.NoError(t, p.WithReadView(func(v *PartitionReadView) error {
			visible, next, scanned, payloadBytes, decodedBytes, err := v.ReadCommittedMetadataPageThrough(cursor, 258, 128, 128, 1<<20)
			require.NoError(t, err)
			require.Positive(t, scanned)
			require.LessOrEqual(t, scanned, 128)
			require.Greater(t, next, cursor)
			require.Positive(t, decodedBytes)
			if page < 2 {
				require.Empty(t, visible)
				require.Equal(t, 128*len("aborted"), payloadBytes)
			} else {
				require.Len(t, visible, 1)
				require.Equal(t, "visible", visible[0].Payload)
			}
			totalScanned += scanned
			cursor = next
			return nil
		}))
	}
	require.Equal(t, 258, totalScanned)
	require.Equal(t, uint64(258), cursor)
}

type sparseMetadataPageStorage struct {
	visibilityBenchmarkStorage
	end uint64
}

func (s *sparseMetadataPageStorage) GetLatestOffset() uint64   { return s.end }
func (s *sparseMetadataPageStorage) GetAbsoluteOffset() uint64 { return s.end }
func (s *sparseMetadataPageStorage) GetFlushedOffset() uint64  { return s.end }
func (s *sparseMetadataPageStorage) ReadMessages(offset uint64, max int) ([]types.Message, error) {
	var result []types.Message
	for _, message := range s.messages {
		if message.Offset >= offset && len(result) < max {
			result = append(result, message)
		}
	}
	return result, nil
}

func TestCommittedMetadataPageScansRetainedRecordsAcrossLargeHoles(t *testing.T) {
	const end = 100000
	storage := &sparseMetadataPageStorage{visibilityBenchmarkStorage: visibilityBenchmarkStorage{messages: []types.Message{
		{Offset: 0, Payload: "registration"},
		{Offset: 99999, Payload: "latest"},
		{Offset: 100000, Payload: "uncommitted"},
	}}, end: end + 1}
	p := NewPartition(0, "orders", storage, nil, config.DefaultConfig())
	t.Cleanup(p.Close)
	p.SetHWM(end)
	require.NoError(t, p.WithReadView(func(v *PartitionReadView) error {
		messages, next, scanned, _, _, err := v.ReadCommittedMetadataPageThrough(0, end, 128, 128, 1<<20)
		require.NoError(t, err)
		require.Equal(t, uint64(end), next)
		require.LessOrEqual(t, scanned, 3)
		require.Len(t, messages, 2)
		require.Equal(t, uint64(99999), messages[1].Offset)

		// Exercise the former logical-window paging algorithm on exactly the
		// same storage and committed visibility boundary.
		var legacyPages, legacyScanned int
		for cursor := uint64(0); cursor < end; {
			window := min(cursor+128, uint64(end))
			_, _, count, _, advanced, err := v.readCommittedMetadataWindow(cursor, window, end, 128, 1<<20, 0)
			require.NoError(t, err)
			if advanced == cursor {
				advanced = window
			}
			legacyScanned += count
			legacyPages++
			cursor = advanced
		}
		require.Greater(t, legacyScanned, 500)
		t.Logf("sparse cut=%d former_pages=%d former_decoded=%d incremental_pages=1 incremental_decoded=%d",
			end, legacyPages, legacyScanned, scanned)
		return nil
	}))
}
