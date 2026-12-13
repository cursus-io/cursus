package topic

import (
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/stretchr/testify/require"
)

func TestApplyDefinitionNotifiesLocalSnapshotRetentionActivation(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.LogDir = t.TempDir()
	cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent = 0, 0
	dm := disk.NewDiskManager(cfg)
	tm := NewTopicManager(cfg, dm, nil)
	defer func() { tm.Stop(); dm.CloseAllHandlers() }()
	definition := DefaultDefinition("events", cfg)
	definition.Partitions = 1
	definition.EventSourcing = true
	require.NoError(t, tm.ApplyDefinition(definition))

	activated := make(chan string, 1)
	tm.SetSnapshotRetentionHook(func(name string) { activated <- name })
	definition = tm.GetTopic("events").Definition()
	definition.Revision++
	definition.Policy.SnapshotRetention = "state"
	require.NoError(t, tm.ApplyDefinition(definition))
	select {
	case name := <-activated:
		require.Equal(t, "events", name)
	case <-time.After(5 * time.Second):
		t.Fatal("state retention activation did not notify this broker")
	}
}
