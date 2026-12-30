package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	clusterController "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func markerCommands(t *testing.T, ch *CommandHandler) (run, begin func(string) string) {
	t.Helper()
	ctx := NewClientContext("", 0)
	run = func(cmd string) string {
		t.Helper()
		resp := ch.HandleCommand(cmd, ctx)
		require.True(t, strings.HasPrefix(resp, "OK "), "%s: %s", cmd, resp)
		return resp
	}
	begin = func(id string) string {
		fields := parseKeyValueArgs(strings.TrimPrefix(run("INIT_PRODUCER_ID transactional_id="+id), "OK "))
		identity := fmt.Sprintf("transactional_id=%s producerId=%s epoch=%s", id, fields["producerId"], fields["epoch"])
		run("BEGIN_TXN " + identity)
		return identity
	}
	return run, begin
}

func TestTransactionalMarkerOffsetExpiry(t *testing.T) {
	ch, tm, cd, dm := newDiskBackedTransactionHandler(t)
	generation := prepareTransactionGroup(t, tm, cd, "input", "workers", "worker")
	require.NoError(t, yaml.Unmarshal([]byte("transaction_marker_offsets: [{group: workers, topic: input}]"), ch.Config))
	store, err := dm.GetHandler("input", 0)
	require.NoError(t, err)
	d := store.(*disk.DiskHandler)
	run, begin := markerCommands(t, ch)
	require.NoError(t, cd.CommitOffset("workers", "input", 0, 0))
	const fetch = "FETCH_OFFSET topic=input group=workers partition=0 include_found=true"
	for cycle := 0; cycle < 2; cycle++ {
		base := uint64(cycle) * 2
		d.SetRetentionPolicy(168, -1)
		source := begin(fmt.Sprintf("source-%d", cycle))
		run("TXN_PUBLISH " + source + " topic=input partition=0 seqNum=1 message=work")
		if cycle == 0 {
			require.NoError(t, d.RollSegmentAt(base+1))
		}
		run("END_TXN " + source + " result=commit")
		p, err := tm.GetTopic("input").GetPartition(0)
		require.NoError(t, err)
		msgs, err := p.ReadCommitted(base, 10)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Equal(t, base, msgs[0].Offset)
		for _, decision := range []string{"abort", "commit"} {
			dest := begin(fmt.Sprintf("process-%d-%s", cycle, decision))
			send := fmt.Sprintf("SEND_OFFSETS_TO_TXN %s topic=input group=workers member=worker generation=%d offsets=P0:%d", dest, generation, base+1)
			run(send)
			run(send)
			require.Equal(t, fmt.Sprintf("OK offset=%d found=true", base), run(fetch))
			end := "END_TXN " + dest + " result=" + decision
			run(end)
			run(end)
			if decision == "abort" {
				require.Equal(t, fmt.Sprintf("OK offset=%d found=true", base), run(fetch))
			}
		}
		require.NoError(t, d.RollSegmentAt(base+2))
		d.SetRetentionPolicy(-1, 1)
		d.EnforceRetention(ch.Config)
		require.Equal(t, base+2, p.OffsetRange().Earliest)
		require.Equal(t, fmt.Sprintf("OK offset=%d found=true", base+2), run(fetch))
		stale := []transaction.OffsetOperation{{Topic: "input", Group: "workers", Offset: base + 1}}
		ch.includeCommitMarker(stale, nil)
		require.Equal(t, base+1, stale[0].Offset)
	}
}

func TestTransactionalMarkerRequiresProof(t *testing.T) {
	ch, tm, cd, _ := newDiskBackedTransactionHandler(t)
	generation := prepareTransactionGroup(t, tm, cd, "input", "workers", "worker")
	run, begin := markerCommands(t, ch)
	source := begin("source")
	run("TXN_PUBLISH " + source + " topic=input partition=0 seqNum=1 message=first")
	run("TXN_PUBLISH " + source + " topic=input partition=0 seqNum=2 message=second")
	run("END_TXN " + source + " result=commit")
	next := begin("next")
	run("TXN_PUBLISH " + next + " topic=input partition=0 seqNum=1 message=third")
	run("END_TXN " + next + " result=commit")
	aborted := begin("aborted")
	run("TXN_PUBLISH " + aborted + " topic=input partition=0 seqNum=1 message=aborted")
	run("END_TXN " + aborted + " result=abort")
	check := func(offset, want uint64) {
		t.Helper()
		ops := []transaction.OffsetOperation{{Group: "workers", Topic: "input", Offset: offset}}
		ch.includeCommitMarker(ops, nil)
		require.Equal(t, want, ops[0].Offset)
	}
	check(2, 2) // Default policy preserves the exact request.
	ch.Config.TransactionMarkerOffsets = []config.TransactionMarkerOffset{{Group: "other", Topic: "input"}, {Group: "workers", Topic: "other"}}
	check(2, 2)
	ch.Config.TransactionMarkerOffsets = []config.TransactionMarkerOffset{{Group: "workers", Topic: "input"}}
	check(0, 0)
	check(1, 1) // The next record is another delivery in the same transaction.
	check(2, 3) // Stop before the next transaction's delivery.
	check(3, 3)
	check(4, 5)
	check(6, 6) // ABORT
	check(7, 7) // HWM
	ops := []transaction.OffsetOperation{{Group: "workers", Topic: "input", Offset: 2}, {Group: "workers", Topic: "input", Partition: 1}}
	ch.includeCommitMarker(ops, nil)
	require.Equal(t, uint64(2), ops[0].Offset)
	dest := begin("dest")
	resp := ch.HandleCommand(fmt.Sprintf("SEND_OFFSETS_TO_TXN %s topic=input group=workers member=worker generation=%d offsets=P0:2", dest, generation+1), NewClientContext("", 0))
	require.False(t, strings.HasPrefix(resp, "OK "), resp)
	tx, err := ch.TxnManager.Status("dest")
	require.NoError(t, err)
	require.Empty(t, tx.Offsets)
	begin("source") // The current producer epoch no longer proves the old decision.
	check(2, 2)
}

func TestTransactionalMarkerRetryAfterEpochChange(t *testing.T) {
	ch, tm, cd, _ := newDiskBackedTransactionHandler(t)
	require.NoError(t, tm.CreateTopic("input", 2, false, false))
	require.NoError(t, cd.RegisterGroup("input", "workers", 2))
	_, err := cd.AddConsumer("workers", "worker")
	require.NoError(t, err)
	journal := filepath.Join(ch.Config.LogDir, "retry.log")
	require.NoError(t, ch.ConfigureTransactionJournal(journal))
	ch.Config.TransactionMarkerOffsets = []config.TransactionMarkerOffset{{Group: "workers", Topic: "input"}}
	run, begin := markerCommands(t, ch)
	source := begin("source")
	run("TXN_PUBLISH " + source + " topic=input partition=0 seqNum=1 message=first")
	run("END_TXN " + source + " result=commit")
	dest := begin("dest")
	send := fmt.Sprintf("SEND_OFFSETS_TO_TXN %s topic=input group=workers member=worker generation=%d offsets=", dest, cd.GetGeneration("workers"))
	run(send + "P0:1")
	begin("source")
	run(send + "P0:1")

	// Recover the open transaction without either the old proof or the policy.
	ch.Config.TransactionMarkerOffsets = nil
	restarted := NewCommandHandler(tm, ch.Config, cd, nil, nil)
	t.Cleanup(func() { require.NoError(t, restarted.Close()) })
	require.NoError(t, restarted.ConfigureTransactionJournal(journal))
	retry, _ := markerCommands(t, restarted)
	retry(send + "P0:1,P1:0")
	retry(send + "P0:1")
	tx, err := restarted.TxnManager.Status("dest")
	require.NoError(t, err)
	require.Len(t, tx.Offsets, 2)
	require.Equal(t, uint64(2), tx.Offsets[0].Offset)
	require.Equal(t, uint64(0), tx.Offsets[1].Offset)
	require.Contains(t, restarted.HandleCommand(send+"P0:0", NewClientContext("", 0)), "transaction offset regression")

	// An explicit 2 replaces the original request for 1, even at the same
	// effective position. A later request for 1 is now a real regression.
	retry(send + "P0:2")
	require.Contains(t, restarted.HandleCommand(send+"P0:1", NewClientContext("", 0)), "transaction offset regression")
	retry("END_TXN " + dest + " result=commit")
	require.Equal(t, "OK offset=2", retry("FETCH_OFFSET topic=input partition=0 group=workers"))
}

func TestTransactionalMarkerReplicaAuthority(t *testing.T) {
	state := fsm.NewBrokerFSM(nil, nil)
	registerRoutingBroker(t, state, "leader")
	registerRoutingBroker(t, state, "local")
	installRoutingTopic(t, state, "input", "leader")
	ch := newCoordinatorRoutingHandler("local", state, nil)
	t.Cleanup(func() { _ = ch.Close() })
	ch.Cluster = clusterController.NewClusterController(context.Background(), ch.Config, ch.Cluster.RaftManager, nil, "local", "127.0.0.1:7000")
	def, ok := state.GetTopicDefinition("input")
	require.True(t, ok)
	op := transaction.OffsetOperation{Topic: "input", Offset: 1}
	meta := state.GetPartitionMetadata("input-0")
	meta.Replicas = []string{"leader", "local"}
	meta.ISR = meta.Replicas
	meta.CommittedHWM = 2
	apply := func() {
		t.Helper()
		data, err := json.Marshal(meta)
		require.NoError(t, err)
		require.Nil(t, state.Apply(&raft.Log{Data: append([]byte("PARTITION:input-0:"), data...)}))
	}
	apply()
	require.True(t, ch.markerReplicaReady(op, def))
	stale := def
	stale.LifecycleEpoch++
	require.False(t, ch.markerReplicaReady(op, stale))
	op.Offset = 2
	require.False(t, ch.markerReplicaReady(op, def))
	op.Offset = 1
	meta.ISR = []string{"leader"}
	apply()
	require.False(t, ch.markerReplicaReady(op, def))
}

func TestTransactionalMarkerPreparedReplay(t *testing.T) {
	ch, tm, cd, _ := newDiskBackedTransactionHandler(t)
	generation := prepareTransactionGroup(t, tm, cd, "input", "workers", "worker")
	journal := filepath.Join(ch.Config.LogDir, "transactions.log")
	require.NoError(t, ch.ConfigureTransactionJournal(journal))
	run, begin := markerCommands(t, ch)
	source := begin("source")
	run("TXN_PUBLISH " + source + " topic=input partition=0 seqNum=1 message=first")
	run("END_TXN " + source + " result=commit")
	ch.Config.TransactionMarkerOffsets = []config.TransactionMarkerOffset{{Group: "workers", Topic: "input"}}
	dest := begin("dest")
	run(fmt.Sprintf("SEND_OFFSETS_TO_TXN %s topic=input group=workers member=worker generation=%d offsets=P0:1", dest, generation))
	ch.transactionStateSyncHook = func(id string) error {
		snapshot, _ := ch.TxnManager.Snapshot(id)
		if err := ch.txnJournal.Append(snapshot); err != nil {
			return err
		}
		if snapshot.State == transaction.StatePrepareCommit {
			return errors.New("lost response after durable prepare")
		}
		return nil
	}
	resp := ch.HandleCommand("END_TXN "+dest+" result=commit", NewClientContext("", 0))
	require.Contains(t, resp, "transaction_sync_failed")
	ch.transactionStateSyncHook = nil
	ch.Config.TransactionMarkerOffsets = nil
	restarted := NewCommandHandler(tm, ch.Config, cd, nil, nil)
	t.Cleanup(func() { require.NoError(t, restarted.Close()) })
	require.NoError(t, restarted.ConfigureTransactionJournal(journal))
	for range 2 {
		require.NoError(t, restarted.RecoverPreparedTransactions())
		require.Equal(t, "OK offset=2", restarted.handleFetchOffset("FETCH_OFFSET topic=input partition=0 group=workers"))
	}
}
