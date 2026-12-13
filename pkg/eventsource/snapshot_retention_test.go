package eventsource

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/stretchr/testify/require"
)

func TestSnapshotRetentionReclaimsOnlyCoveredHistoryAndRestarts(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	cfg.RetentionCheckIntervalMS, cfg.CompactionCheckIntervalMS = 60000, 60000
	policy := topic.DefaultPolicy()
	policy.SnapshotRetention = "state"
	policy.RetentionBytes = 1

	open := func(restart bool) (*Handler, *topic.TopicManager, *disk.DiskManager, *disk.DiskHandler) {
		dm := disk.NewDiskManager(cfg)
		tm := topic.NewTopicManager(cfg, dm, &fakeStreamManager{})
		if restart {
			require.NoError(t, tm.RestoreTopics())
		} else {
			require.NoError(t, tm.CreateTopicWithPolicy("orders", 1, false, true, policy))
		}
		h := NewHandler(tm)
		storage, err := dm.GetHandler("orders", 0)
		require.NoError(t, err)
		return h, tm, dm, storage.(*disk.DiskHandler)
	}
	closeAll := func(h *Handler, tm *topic.TopicManager, dm *disk.DiskManager) {
		require.NoError(t, h.Close())
		tm.Stop()
		dm.CloseAllHandlers()
	}

	h, tm, dm, storage := open(false)
	defer func() {
		if h != nil {
			closeAll(h, tm, dm)
		}
	}()
	require.Contains(t, h.HandleAppendStream("APPEND_STREAM topic=orders key=a version=1 message=a1"), "OK")
	require.Contains(t, h.HandleAppendStream("APPEND_STREAM topic=orders key=b version=1 message=b1"), "OK")
	require.NoError(t, storage.RollSegmentAt(2))
	segment := storage.GetSegmentPath(0)
	before, err := os.Stat(segment)
	require.NoError(t, err)
	require.Positive(t, before.Size())

	require.Contains(t, h.HandleSaveSnapshot("SAVE_SNAPSHOT topic=orders key=a version=1 message=state-a1"), "OK")
	require.NoError(t, h.RefreshSnapshotRetention("orders"))
	storage.EnforceRetention(cfg)
	require.FileExists(t, segment)
	require.Contains(t, h.HandleSaveSnapshot("SAVE_SNAPSHOT topic=orders key=b version=1 message=state-b1"), "OK")
	require.NoError(t, h.RefreshSnapshotRetention("orders"))
	storage.EnforceRetention(cfg)
	require.NoFileExists(t, segment)
	require.Equal(t, uint64(2), storage.GetFirstOffset())
	work := storage.RetentionTimeWorkSnapshot()
	require.Positive(t, work.ReadBytes)
	require.Positive(t, work.Records)
	require.Contains(t, h.HandleAppendStream("APPEND_STREAM topic=orders key=a version=2 message=a2"), "OK")
	closeAll(h, tm, dm)
	h = nil

	h, tm, dm, _ = open(true)
	version, _, err := h.CurrentVersion("orders", "a")
	require.NoError(t, err)
	require.Equal(t, uint64(2), version)
	require.Contains(t, h.HandleAppendStream("APPEND_STREAM topic=orders key=a version=3 message=a3"), "OK")
	envelope, batch := readStreamForTest(t, h.HandleReadStream, "READ_STREAM topic=orders key=a")
	require.Equal(t, "OK", envelope["status"])
	require.Equal(t, float64(1), envelope["snapshot"].(map[string]any)["version"])
	require.Len(t, batch.Messages, 2)
}

func TestSnapshotRetentionHoldsHistoryAfterSnapshotCorruption(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	cfg.RetentionCheckIntervalMS, cfg.CompactionCheckIntervalMS = 60000, 60000
	policy := topic.DefaultPolicy()
	policy.SnapshotRetention = "state"
	policy.RetentionBytes = 1

	dm := disk.NewDiskManager(cfg)
	tm := topic.NewTopicManager(cfg, dm, &fakeStreamManager{})
	require.NoError(t, tm.CreateTopicWithPolicy("orders", 1, false, true, policy))
	h := NewHandler(tm)
	storageRef, err := dm.GetHandler("orders", 0)
	require.NoError(t, err)
	storage := storageRef.(*disk.DiskHandler)
	require.Contains(t, h.HandleAppendStream("APPEND_STREAM topic=orders key=a version=1 message=a1"), "OK")
	require.NoError(t, storage.RollSegmentAt(1))
	require.Contains(t, h.HandleSaveSnapshot("SAVE_SNAPSHOT topic=orders key=a version=1 message=state-a1"), "OK")
	require.NoError(t, h.Close())
	tm.Stop()
	dm.CloseAllHandlers()

	snapshotPath := filepath.Join(cfg.LogDir, "orders", "partition_0", "partition_0_snapshots_v2.dat")
	data, err := os.ReadFile(snapshotPath)
	require.NoError(t, err)
	require.NotEmpty(t, data)
	data[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(snapshotPath, data, 0o600))

	dm = disk.NewDiskManager(cfg)
	defer dm.CloseAllHandlers()
	tm = topic.NewTopicManager(cfg, dm, &fakeStreamManager{})
	require.NoError(t, tm.RestoreTopics())
	defer tm.Stop()
	h = NewHandler(tm)
	defer func() { require.NoError(t, h.Close()) }()
	storageRef, err = dm.GetHandler("orders", 0)
	require.NoError(t, err)
	storage = storageRef.(*disk.DiskHandler)
	storage.EnforceRetention(cfg)
	require.FileExists(t, storage.GetSegmentPath(0))
	require.Equal(t, uint64(0), storage.GetFirstOffset())
}

func TestSnapshotRetentionRejectsUncheckedSnapshotFormats(t *testing.T) {
	store, err := NewSnapshotStore(t.TempDir(), 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	require.NoError(t, store.Save("empty", 0, "initial"))
	_, _, err = store.VerifiedVersions()
	require.ErrorContains(t, err, "version-zero snapshot")

	legacyDir := t.TempDir()
	record, err := encodeSnapshotRecord("legacy", 1, "state")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(legacyDir, "partition_0_snapshots.dat"), record[:len(record)-4], 0o600))
	legacyStore, err := NewSnapshotStore(legacyDir, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, legacyStore.Close()) }()
	_, _, err = legacyStore.VerifiedVersions()
	require.ErrorContains(t, err, "legacy snapshot")
}

func TestSnapshotRetentionVerificationReadsOnlyNewRecords(t *testing.T) {
	store, err := NewSnapshotStore(t.TempDir(), 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	require.NoError(t, store.Save("a", 1, "aaa"))
	require.NoError(t, store.Save("b", 1, "bbbb"))
	versions, _, err := store.VerifiedVersions()
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{"a": 1, "b": 1}, versions)
	require.Equal(t, SnapshotVerificationWork{ReadPayloadBytes: 7, DecodedRecords: 2}, store.VerificationWorkSnapshot())

	_, _, err = store.VerifiedVersions()
	require.NoError(t, err)
	require.NoError(t, store.Save("c", 1, "cc"))
	_, _, err = store.VerifiedVersions()
	require.NoError(t, err)
	require.Equal(t, SnapshotVerificationWork{ReadPayloadBytes: 9, DecodedRecords: 3, CacheHits: 4}, store.VerificationWorkSnapshot())
}
