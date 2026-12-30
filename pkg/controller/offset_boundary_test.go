package controller

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestOffsetBoundaryRecoveryFence(t *testing.T) {
	ch, tm, cd, _ := newDiskBackedTransactionHandler(t)
	require.NoError(t, tm.CreateTopic("inputs", 2, false, false))
	require.NoError(t, tm.PublishToPartitionWithAck("inputs", 1, &types.Message{Payload: "one"}))
	require.NoError(t, cd.RegisterGroup("inputs", "workers", 2))
	require.NoError(t, cd.CommitOffset("workers", "inputs", 1, 1))
	p, err := tm.GetTopic("inputs").GetPartition(1)
	require.NoError(t, err)
	list := func(suffix string) string {
		return ch.HandleCommand("LIST_OFFSETS topic=inputs"+suffix, NewClientContext("", 0))
	}
	const healthy = "OK topic=inputs partitions=2 offsets=P0:earliest=0:latest=0:leo=0:hwm=0,P1:earliest=0:latest=1:leo=1:hwm=1"
	require.Equal(t, healthy, list(""))
	p.MarkReconciliationPending(errors.New("private storage detail"))
	require.Equal(t, "OK topic=inputs partitions=1 offsets=P0:earliest=0:latest=0:leo=0:hwm=0", list(" partition=0"))
	for _, suffix := range []string{" partition=1", ""} {
		t.Run("list"+suffix, func(t *testing.T) {
			require.Equal(t, "ERROR: partition_recovery_pending topic=inputs partition=1", list(suffix))
			require.True(t, protocol.ClassifyErrorCode("partition_recovery_pending").Retryable)
		})
	}
	for _, group := range []string{"workers", "new"} {
		t.Run("stream-"+group, func(t *testing.T) {
			_, err := ch.resolveOffset(p, "inputs", CommonArgs{GroupName: group, PartitionID: 1, AutoOffsetReset: "latest"})
			require.ErrorContains(t, err, "partition_recovery_pending")
		})
	}
	args := CommonArgs{GroupName: "new", PartitionID: 1, AutoOffsetReset: "latest"}
	ctx := NewClientContext("new", 0)
	_, err = ch.readFromTopic("inputs", args, ctx, 1)
	require.EqualError(t, err, "ERROR: partition_recovery_pending topic=inputs partition=1")
	require.Empty(t, ctx.OffsetCache)
	require.NoError(t, p.CompleteReconciliation(p.ReconciliationError(), 1))
	require.Equal(t, healthy, list(""))
	require.Equal(t, "OK offset=1 found=true", ch.handleFetchOffset("FETCH_OFFSET topic=inputs partition=1 group=workers include_found=true"))
}

func TestIdleGroupMarkerRetentionBoundary(t *testing.T) {
	ch, tm, cd, dm := newDiskBackedTransactionHandler(t)
	require.NoError(t, tm.CreateTopic("events", 1, false, false))
	require.NoError(t, cd.RegisterGroup("events", "idle", 1))
	ctx := NewClientContext("", 0)
	run := func(command string) string {
		t.Helper()
		response := ch.HandleCommand(command, ctx)
		require.True(t, strings.HasPrefix(response, "OK "), "%s: %s", command, response)
		return response
	}
	fields := parseKeyValueArgs(strings.TrimPrefix(run("INIT_PRODUCER_ID transactional_id=marker"), "OK "))
	identity := fmt.Sprintf("transactional_id=marker producerId=%s epoch=%s", fields["producerId"], fields["epoch"])
	run("BEGIN_TXN " + identity)
	run("TXN_PUBLISH " + identity + " topic=events partition=0 seqNum=1 message=delivered")
	storage, err := dm.GetHandler("events", 0)
	require.NoError(t, err)
	d := storage.(*disk.DiskHandler)
	require.NoError(t, d.RollSegmentAt(1)) // Isolate the control record in its own segment.
	run("END_TXN " + identity + " result=commit")
	require.Equal(t, []string{"delivered"}, readCommittedPayloads(t, tm, "events"))
	require.NoError(t, cd.CommitOffset("idle", "events", 0, 1))
	args := CommonArgs{GroupName: "idle", PartitionID: 0, ReadIsolation: ReadIsolationCommitted}
	cursor := NewClientContext("idle", 0)
	msgs, err := ch.readFromTopic("events", args, cursor, 10)
	require.NoError(t, err)
	require.Empty(t, msgs)
	require.Equal(t, uint64(2), cursor.OffsetCache[consumerOffsetCacheKey("events", args)])
	const fetch = "FETCH_OFFSET topic=events partition=0 group=idle include_found=true"
	require.Equal(t, "OK offset=1 found=true", run(fetch))
	raw, err := d.ReadMessages(1, 1)
	require.NoError(t, err)
	require.Len(t, raw, 1)
	require.Equal(t, types.TransactionMarkerCommit, raw[0].TransactionMarker)
	require.NoError(t, d.RollSegmentAt(2))
	d.SetRetentionPolicy(-1, 1)
	d.EnforceRetention(ch.Config)
	require.Equal(t, "OK topic=events partitions=1 offsets=P0:earliest=2:latest=2:leo=2:hwm=2", run("LIST_OFFSETS topic=events"))
	_, err = ch.readFromTopic("events", args, NewClientContext("idle", 0), 10)
	var outside *types.OffsetOutOfRangeError
	require.ErrorAs(t, err, &outside)
	require.Equal(t, types.OffsetOutOfRangeError{Requested: 1, Earliest: 2, Latest: 2}, *outside)
	require.Equal(t, "OK offset=1 found=true", run(fetch))

	// A requested reset selects a stream position without rewriting the commit.
	p, err := tm.GetTopic("events").GetPartition(0)
	require.NoError(t, err)
	offset, err := ch.resolveOffset(p, "events", args)
	require.NoError(t, err)
	require.Equal(t, uint64(1), offset)
	args.AutoOffsetReset = "earliest"
	offset, err = ch.resolveOffset(p, "events", args)
	require.NoError(t, err)
	require.Equal(t, uint64(2), offset)
	require.Equal(t, "OK offset=1 found=true", run(fetch))
}
