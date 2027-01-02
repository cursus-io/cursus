package topic

import (
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

type maintenanceViewStorage struct {
	visibilityBenchmarkStorage
	foreground, maintenance int
}

func (s *maintenanceViewStorage) ReadMessages(offset uint64, max int) ([]types.Message, error) {
	s.foreground++
	return s.visibilityBenchmarkStorage.ReadMessages(offset, max)
}

func (s *maintenanceViewStorage) ReadMessagesBounded(offset uint64, max, maxBytes int, oversized bool) ([]types.Message, int, error) {
	s.foreground++
	records, err := s.visibilityBenchmarkStorage.ReadMessages(offset, max)
	if err != nil {
		return nil, 0, err
	}
	return fitMessagesToDecodedBudget(records, maxBytes, oversized)
}

func (s *maintenanceViewStorage) ReadMessagesForMaintenance(offset uint64, max, maxBytes int, oversized bool) ([]types.Message, int, error) {
	s.maintenance++
	records, err := s.visibilityBenchmarkStorage.ReadMessages(offset, max)
	if err != nil {
		return nil, 0, err
	}
	return fitMessagesToDecodedBudget(records, maxBytes, oversized)
}

func TestConsumerHistoryCachePolicyIsViewScopedAndPreservesVisibility(t *testing.T) {
	storage := &maintenanceViewStorage{visibilityBenchmarkStorage: visibilityBenchmarkStorage{messages: []types.Message{
		{Offset: 0, Payload: "transaction", TransactionalID: "tx", Epoch: 1, TransactionState: types.TransactionStateOpen},
		{Offset: 1, Payload: "independent"},
		{Offset: 2, TransactionalID: "tx", Epoch: 1, TransactionMarker: types.TransactionMarkerCommit},
	}}}
	p := NewPartition(0, config.ConsumerOffsetsTopicName, storage, nil, config.DefaultConfig())
	defer p.Close()
	for _, message := range storage.messages {
		p.indexTransactionMessage(message)
	}
	p.SetHWM(3)
	var expired *PartitionReadView
	require.NoError(t, p.WithReadView(func(view *PartitionReadView) error {
		expired = view
		require.NoError(t, view.UseConsumerHistoryScanCache())
		raw, err := view.ReadMessages(0, 10)
		require.NoError(t, err)
		require.Len(t, raw, 3)
		bounded, _, err := view.ReadMessagesBounded(0, 10, 4096, true)
		require.NoError(t, err)
		require.Equal(t, raw, bounded)
		visible, next, _, _, _, err := view.ReadCommittedMetadataPageThrough(0, 2, 10, 128, 4096)
		require.NoError(t, err)
		require.Len(t, visible, 1)
		require.Equal(t, "independent", visible[0].Payload, "a later COMMIT must not change the captured visibility cut")
		require.Equal(t, uint64(2), next)
		return nil
	}))
	require.Equal(t, 3, storage.maintenance)
	require.Zero(t, storage.foreground)
	require.Error(t, expired.UseConsumerHistoryScanCache())
	require.NoError(t, p.WithReadView(func(view *PartitionReadView) error {
		_, _, err := view.ReadMessagesBounded(0, 1, 4096, true)
		return err
	}))
	require.Equal(t, 1, storage.foreground, "a later foreground view keeps ordinary caching")
	require.Equal(t, 3, storage.maintenance)
	require.Error(t, (&PartitionReadView{p: p, active: true, offline: true}).UseConsumerHistoryScanCache())
	require.Error(t, (&PartitionReadView{p: p, active: true, snapshotCut: &SnapshotReadCut{}}).UseConsumerHistoryScanCache())
	other := NewPartition(0, "orders", &visibilityBenchmarkStorage{}, nil, config.DefaultConfig())
	defer other.Close()
	require.NoError(t, other.WithReadView(func(view *PartitionReadView) error {
		require.Error(t, view.UseConsumerHistoryScanCache())
		return nil
	}))
}
