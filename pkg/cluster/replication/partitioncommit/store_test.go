package partitioncommit

import (
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"
)

func TestDurablePartitionCommitSurvivesRestartAndFencesFormerLeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commit.db")
	partition := Partition{TopicInstanceID: "orders-instance", ID: 2}
	old := Generation{LifecycleEpoch: 1, LeaderEpoch: 3, ISRRevision: 8}
	next := Generation{LifecycleEpoch: 1, LeaderEpoch: 4, ISRRevision: 9}
	boundary := Boundary{End: 32, Digest: sha256.Sum256([]byte("committed prefix"))}
	seed := Evidence{Generation: old}
	accepted := Evidence{Generation: old, Boundary: boundary}

	store, err := Open(path)
	require.NoError(t, err)
	require.ErrorIs(t, store.Record(partition, accepted), ErrUnknown)
	require.NoError(t, store.Initialize(partition, seed))
	require.NoError(t, store.Record(partition, accepted))
	require.NoError(t, store.Record(partition, accepted))
	require.ErrorIs(t, store.Fence(partition, seed, next), ErrFenced)
	require.NoError(t, store.Close())

	store, err = Open(path)
	require.NoError(t, err)
	require.NoError(t, store.Fence(partition, accepted, next))
	require.NoError(t, store.Fence(partition, accepted, next))
	require.NoError(t, store.Close())

	store, err = Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	recovered, err := store.Read(partition)
	require.NoError(t, err)
	require.Equal(t, Evidence{Generation: next, Boundary: boundary}, recovered)
	require.ErrorIs(t, store.Record(partition, Evidence{Generation: old, Boundary: Boundary{End: 48, Digest: sha256.Sum256([]byte("old leader"))}}), ErrFenced)
	require.ErrorIs(t, store.Record(partition, Evidence{Generation: next, Boundary: Boundary{End: 31, Digest: boundary.Digest}}), ErrRegression)
	require.ErrorIs(t, store.Record(partition, Evidence{Generation: next, Boundary: Boundary{End: 32, Digest: sha256.Sum256([]byte("different prefix"))}}), ErrConflict)
	require.ErrorIs(t, store.Initialize(partition, seed), ErrFenced)
}

func TestPartitionCommitEvidenceSeparatesIncarnationsAndRejectsCorruption(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "commit.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	generation := Generation{LifecycleEpoch: 1, LeaderEpoch: 1, ISRRevision: 1}
	partition := Partition{TopicInstanceID: "old-instance", ID: 0}
	other := Partition{TopicInstanceID: "old-instance", ID: 1}
	recreated := Partition{TopicInstanceID: "new-instance", ID: 0}
	seed := Evidence{Generation: generation}
	require.NoError(t, store.Initialize(partition, seed))
	require.NoError(t, store.Initialize(other, seed))
	_, err = store.Read(recreated)
	require.ErrorIs(t, err, ErrUnknown)

	key, err := partition.key()
	require.NoError(t, err)
	require.NoError(t, store.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(evidenceBucket)
		corrupt := append([]byte(nil), bucket.Get(key)...)
		corrupt[0] ^= 1
		return bucket.Put(key, corrupt)
	}))

	_, err = store.Read(partition)
	require.ErrorIs(t, err, ErrCorrupt)
	require.ErrorIs(t, store.Initialize(partition, seed), ErrCorrupt)
	unaffected, err := store.Read(other)
	require.NoError(t, err)
	require.Equal(t, seed, unaffected)
}
