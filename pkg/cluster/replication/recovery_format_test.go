package replication

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/stretchr/testify/require"
)

func TestEnsureRaftRecoveryFormatCreatesAndValidatesCurrentMarker(t *testing.T) {
	directory := t.TempDir()
	require.NoError(t, ensureRaftRecoveryFormat(directory))
	// #nosec G304 -- the marker path is fixed beneath t.TempDir.
	data, err := os.ReadFile(filepath.Join(directory, raftFormatMarkerName))
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(raftFormatVersionCurrent)+"\n", string(data))
	require.NoError(t, ensureRaftRecoveryFormat(directory))
}

func TestEnsureRaftRecoveryFormatAcceptsLegacyMarkerWithoutMutatingIt(t *testing.T) {
	directory := t.TempDir()
	markerPath := filepath.Join(directory, raftFormatMarkerName)
	require.NoError(t, os.WriteFile(markerPath, []byte(strconv.Itoa(fsm.SnapshotVersionLegacyEpoch)+"\n"), 0o600))

	require.NoError(t, ensureRaftRecoveryFormat(directory))
	data, err := os.ReadFile(markerPath)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(fsm.SnapshotVersionLegacyEpoch)+"\n", string(data))
}

func TestUpgradeRaftRecoveryFormatAtomicallyMigratesLegacyMarker(t *testing.T) {
	directory := t.TempDir()
	markerPath := filepath.Join(directory, raftFormatMarkerName)
	require.NoError(t, os.WriteFile(markerPath, []byte(strconv.Itoa(fsm.SnapshotVersionLegacyEpoch)+"\n"), 0o600))

	require.NoError(t, upgradeRaftRecoveryFormat(directory))
	data, err := os.ReadFile(markerPath)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(raftFormatVersionCurrent)+"\n", string(data))
	require.NoError(t, upgradeRaftRecoveryFormat(directory))
}

func TestUpgradeRaftRecoveryFormatFromRetentionTimeVersion(t *testing.T) {
	directory := t.TempDir()
	marker := filepath.Join(directory, raftFormatMarkerName)
	require.NoError(t, os.WriteFile(marker, []byte("12\n"), 0600))
	require.NoError(t, ensureRaftRecoveryFormat(directory))
	data, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "12\n", string(data), "failed recovery must remain rollback safe")
	require.NoError(t, upgradeRaftRecoveryFormat(directory))
	data, err = os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(raftFormatVersionCurrent)+"\n", string(data), "upgrade completes before advertising capability")
}

func TestUpgradeRaftRecoveryFormatFromHistoryVersion(t *testing.T) {
	directory := t.TempDir()
	marker := filepath.Join(directory, raftFormatMarkerName)
	require.NoError(t, os.WriteFile(marker, []byte("13\n"), 0600))
	require.NoError(t, ensureRaftRecoveryFormat(directory))
	data, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "13\n", string(data), "validation alone must not prevent rollback")
	require.NoError(t, upgradeRaftRecoveryFormat(directory))
	data, err = os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(raftFormatVersionCurrent)+"\n", string(data))
}

func TestEnsureRaftRecoveryFormatRejectsUnmarkedPersistedState(t *testing.T) {
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, "raft.db"), []byte("legacy"), 0o600))

	err := ensureRaftRecoveryFormat(directory)
	require.ErrorIs(t, err, fsm.ErrUnsupportedRecoveryProtocol)
	require.Contains(t, err.Error(), "clean bootstrap")
	require.NoFileExists(t, filepath.Join(directory, raftFormatMarkerName))
}

func TestUpgradeRaftRecoveryFormatFromPreviousConsumerRuntime(t *testing.T) {
	for _, version := range []string{"14", "15"} {
		t.Run(version, func(t *testing.T) {
			directory := t.TempDir()
			marker := filepath.Join(directory, raftFormatMarkerName)
			previous := version + "\n"
			require.NoError(t, os.WriteFile(marker, []byte(previous), 0o600))
			require.NoError(t, ensureRaftRecoveryFormat(directory))
			data, err := os.ReadFile(marker)
			require.NoError(t, err)
			require.Equal(t, previous, string(data), "validation preserves the old marker until recovery succeeds")
			require.NoError(t, upgradeRaftRecoveryFormat(directory))
			data, err = os.ReadFile(marker)
			require.NoError(t, err)
			require.Equal(t, "16\n", string(data), "publish the new marker before advertising protocol 13")
		})
	}
}

func TestEnsureRaftRecoveryFormatRejectsUnknownMarker(t *testing.T) {
	directory := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(directory, raftFormatMarkerName), []byte("8\n"), 0o600))

	err := ensureRaftRecoveryFormat(directory)
	require.True(t, errors.Is(err, fsm.ErrUnsupportedRecoveryProtocol))
}

func TestEnsureRaftRecoveryFormatSyncsContainingDirectory(t *testing.T) {
	directory := t.TempDir()
	original := syncRaftDirectoryFn
	t.Cleanup(func() { syncRaftDirectoryFn = original })
	var synced string
	syncRaftDirectoryFn = func(path string) error {
		synced = path
		return nil
	}

	require.NoError(t, ensureRaftRecoveryFormat(directory))
	require.Equal(t, directory, synced)
}

func TestEnsureRaftRecoveryFormatFailsWhenDirectorySyncFails(t *testing.T) {
	directory := t.TempDir()
	original := syncRaftDirectoryFn
	t.Cleanup(func() { syncRaftDirectoryFn = original })
	want := errors.New("directory sync failed")
	syncRaftDirectoryFn = func(string) error { return want }

	err := ensureRaftRecoveryFormat(directory)
	require.ErrorIs(t, err, want)
	require.Contains(t, err.Error(), "sync Raft format marker directory")
}

func TestPartitionLocalCommitFormatDoesNotDowngrade(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, ensureRaftRecoveryFormat(dir))
	require.NoError(t, upgradeRaftRecoveryFormatTo(dir, raftFormatVersionPartitionLocalCommit))
	require.NoError(t, ensureRaftRecoveryFormat(dir))
	require.NoError(t, upgradeRaftRecoveryFormat(dir))
	version, err := readRaftFormatMarker(dir)
	require.NoError(t, err)
	require.Equal(t, raftFormatVersionPartitionLocalCommit, version)

	require.NoError(t, upgradeRaftRecoveryFormatTo(dir, raftFormatVersionPartitionLocalReadmission))
	require.NoError(t, upgradeRaftRecoveryFormatTo(dir, raftFormatVersionPartitionLocalCommit))
	require.NoError(t, upgradeRaftRecoveryFormat(dir))
	version, err = readRaftFormatMarker(dir)
	require.NoError(t, err)
	require.Equal(t, raftFormatVersionPartitionLocalReadmission, version)
}
