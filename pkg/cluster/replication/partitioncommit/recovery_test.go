package partitioncommit

import (
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestRecoverCommittedPrefixRejectsMissingAndDivergentDisk(t *testing.T) {
	openLog := func(payloads ...string) *disk.DiskHandler {
		t.Helper()
		cfg := config.DefaultConfig()
		cfg.LogDir = t.TempDir()
		cfg.DiskMinFreeBytes = 1
		cfg.DiskMinFreePercent = 0.1
		log, err := disk.NewDiskHandler(cfg, "orders", 0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, log.Close()) })
		for offset, payload := range payloads {
			require.NoError(t, log.WriteBatchSync([]types.DiskMessage{{Topic: "orders", Offset: uint64(offset), Payload: payload}}))
		}
		return log
	}
	partition := Partition{TopicInstanceID: "orders-instance", ID: 0}
	generation := Generation{LifecycleEpoch: 1, LeaderEpoch: 3, ISRRevision: 4}
	leader := openLog("acknowledged", "in flight")
	boundary, _, err := ReadBoundary(t.Context(), leader, 0, 1)
	require.NoError(t, err)
	evidence := Evidence{Generation: generation, Boundary: boundary}

	path := filepath.Join(t.TempDir(), "commit.db")
	journal, err := Open(path)
	require.NoError(t, err)
	require.NoError(t, journal.Initialize(partition, Evidence{Generation: generation}))
	require.NoError(t, journal.Record(partition, evidence))
	require.NoError(t, journal.Close())

	journal, err = Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, journal.Close()) })
	matching := openLog("acknowledged", "different uncommitted tail")
	recovered, content, err := journal.VerifyRecovery(t.Context(), partition, matching)
	require.NoError(t, err)
	require.Equal(t, evidence, recovered)
	require.NoError(t, matching.CheckContentGenerationContext(t.Context(), content))

	_, _, err = journal.VerifyRecovery(t.Context(), partition, openLog("other value"))
	require.ErrorIs(t, err, ErrConflict)
	_, _, err = journal.VerifyRecovery(t.Context(), partition, openLog())
	require.ErrorContains(t, err, "verify partition commit prefix")
	actual, err := journal.Read(partition)
	require.NoError(t, err)
	require.Equal(t, evidence, actual, "failed recovery must preserve the durable floor")
}
