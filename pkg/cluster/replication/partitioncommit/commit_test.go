package partitioncommit

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCommitWaitsForEntireEffectiveISRAndRetriesSameBoundary(t *testing.T) {
	partition := Partition{TopicInstanceID: "topic-instance", ID: 0}
	generation := Generation{LifecycleEpoch: 1, LeaderEpoch: 4, ISRRevision: 2}
	boundary := Evidence{Generation: generation, Boundary: Boundary{End: 32, Digest: sha256.Sum256([]byte("records"))}}
	isr := []Replica{{ID: "leader", Incarnation: "1"}, {ID: "follower", Incarnation: "1"}}
	receipts := []DataReceipt{{Partition: partition, Replica: isr[0], Evidence: boundary, Synced: true}, {Partition: partition, Replica: isr[1], Evidence: boundary}}
	stores := make(map[Replica]*Store)
	for _, replica := range isr {
		store, err := Open(filepath.Join(t.TempDir(), "witness.db"))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		require.NoError(t, store.Initialize(partition, Evidence{Generation: generation}))
		stores[replica] = store
	}
	syncFailure := errors.New("local witness sync failed")
	failFollower := true
	install := func(_ context.Context, member Replica, p Partition, e Evidence) (WitnessReceipt, error) {
		if failFollower && member == isr[1] {
			return WitnessReceipt{}, syncFailure
		}
		if err := stores[member].Record(p, e); err != nil {
			return WitnessReceipt{}, err
		}
		return WitnessReceipt{Partition: p, Replica: member, Evidence: e}, nil
	}
	require.ErrorContains(t, Commit(t.Context(), partition, boundary, isr, 1, true, receipts, install), "append receipt")
	err := Commit(t.Context(), partition, boundary, isr, 1, false, receipts, install)
	require.ErrorIs(t, err, syncFailure)
	require.ErrorIs(t, err, ErrCommitUncertain)
	installed, err := stores[isr[0]].Read(partition)
	require.NoError(t, err)
	require.Equal(t, boundary, installed)
	failFollower = false
	require.NoError(t, Commit(t.Context(), partition, boundary, isr, 1, false, receipts, install))
	installed, err = stores[isr[1]].Read(partition)
	require.NoError(t, err)
	require.Equal(t, boundary, installed)

	require.Error(t, Commit(t.Context(), partition, boundary, isr, 1, false, receipts[:1], install))
	wrongPartition := append([]DataReceipt(nil), receipts...)
	wrongPartition[1].Partition.ID++
	require.ErrorContains(t, Commit(t.Context(), partition, boundary, isr, 1, false, wrongPartition, install), "append receipt")

	successor := Generation{LifecycleEpoch: 1, LeaderEpoch: 5, ISRRevision: 3}
	require.NoError(t, stores[isr[0]].Fence(partition, boundary, successor))
	require.ErrorIs(t, Commit(t.Context(), partition, boundary, isr, 1, false, receipts, install), ErrFenced)
	next := Evidence{Generation: successor, Boundary: Boundary{End: 33, Digest: sha256.Sum256([]byte("next record"))}}
	one := []DataReceipt{{Partition: partition, Replica: isr[0], Evidence: next, Synced: true}}
	require.NoError(t, Commit(t.Context(), partition, next, isr[:1], 1, true, one, install))
	require.Error(t, Commit(t.Context(), partition, next, isr[:1], 2, true, one, install))
}
