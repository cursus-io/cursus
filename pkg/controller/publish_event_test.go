package controller

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestPublishEventCommandAndTransactionShareIdentity(t *testing.T) {
	ch, tm, _, _ := newDiskBackedTransactionHandler(t)
	ctx := NewClientContext("", 0)
	require.Contains(t, ch.HandleCommand("CREATE topic=event-publish partitions=1 min_in_sync_replicas=1", ctx), "OK ")

	const publish = "PUBLISH topic=event-publish partition=0 acks=all producerId=importer event_id=order:7-paid key=order-7 event_type=paid schema_version=2 aggregate_version=1 metadata={\"source\": \"one\"} message=payment applied"
	for _, tc := range []struct {
		command string
		code    string
	}{
		{strings.Replace(publish, "event_id=order:7-paid", "event_id=bad/id", 1), "invalid_event_id"},
		{strings.Replace(publish, "event_id=order:7-paid", "event_id=", 1), "invalid_event_id"},
		{strings.Replace(publish, " partition=0", "", 1), "invalid_partition"},
		{strings.Replace(publish, "acks=all", "acks=1", 1), "invalid_acks"},
		{strings.Replace(publish, "event_type=paid", "event_check=true event_type=paid", 1), "internal_command_unauthorized"},
		{strings.Replace(publish, "acks=all", "acks=all seqNum=1", 1), "invalid_seq_num"},
	} {
		require.Contains(t, ch.HandleCommand(tc.command, ctx), tc.code)
	}
	var ack types.AckResponse
	reply := ch.HandleCommand(publish, ctx)
	require.NoError(t, json.Unmarshal([]byte(reply), &ack), reply)
	require.Equal(t, "OK", ack.Status)
	require.Equal(t, uint64(0), ack.LastOffset)
	require.JSONEq(t, reply, ch.HandleCommand(publish, ctx))
	require.Contains(t, ch.HandleCommand(strings.Replace(publish, "aggregate_version=1", "aggregate_version=2", 1), ctx), "event_id_conflict")
	require.Contains(t, ch.HandleCommand(strings.Replace(publish, "message=payment applied", "message=different", 1), ctx), "event_id_conflict")

	producer, epoch := initTransactionSession(t, ch, ctx, "migration-txn")
	prefix := fmt.Sprintf("transactional_id=migration-txn producerId=%s epoch=%s", producer, epoch)
	require.Contains(t, ch.HandleCommand("BEGIN_TXN "+prefix, ctx), "OK ")
	retry := "TXN_PUBLISH " + prefix + " topic=event-publish partition=0 seqNum=1 event_id=order:7-paid key=order-7 event_type=paid schema_version=2 aggregate_version=1 metadata={\"source\": \"one\"} message=payment applied"
	for _, tc := range []struct {
		command string
		code    string
	}{
		{strings.Replace(retry, "event_id=order:7-paid", "event_id=bad/id", 1), "invalid_event_id"},
		{strings.Replace(retry, "event_id=order:7-paid", "event_id=", 1), "invalid_event_id"},
		{strings.Replace(retry, " partition=0", "", 1), "invalid_partition"},
		{strings.Replace(retry, "schema_version=2", "schema_version=bad", 1), "invalid_schema_version"},
		{strings.Replace(retry, "aggregate_version=1", "aggregate_version=2", 1), "event_id_conflict"},
		{strings.Replace(retry, "metadata={\"source\": \"one\"}", "metadata={\"source\": \"two\"}", 1), "event_id_conflict"},
	} {
		require.Contains(t, ch.HandleCommand(tc.command, ctx), tc.code)
	}
	duplicate := ch.HandleCommand(retry, ctx)
	require.Contains(t, duplicate, "appended=false duplicate=true")
	require.Contains(t, duplicate, "offset=0")
	require.Equal(t, duplicate, ch.HandleCommand(retry, ctx))
	require.Contains(t, ch.HandleCommand(strings.Replace(retry, "message=payment applied", "message=different", 1), ctx), "transaction_publish_failed")
	fresh := "TXN_PUBLISH " + prefix + " topic=event-publish partition=0 seqNum=2 event_id=order:7-shipped key=order-7 message=shipped"
	require.Contains(t, ch.HandleCommand(fresh, ctx), "appended=true")
	require.Contains(t, ch.HandleCommand(strings.Replace(publish, "event_id=order:7-paid key=order-7 event_type=paid schema_version=2 aggregate_version=1 metadata={\"source\": \"one\"} message=payment applied", "event_id=order:7-shipped key=order-7 message=shipped", 1), ctx), "event_id_pending")
	require.Contains(t, ch.HandleCommand(fresh, ctx), "appended=true")
	require.Contains(t, ch.HandleCommand("END_TXN "+prefix+" result=commit", ctx), "state=committed")
	require.Equal(t, []string{"payment applied", "shipped"}, readCommittedPayloads(t, tm, "event-publish"))
	partition, err := tm.GetTopic("event-publish").GetPartition(0)
	require.NoError(t, err)
	records, err := partition.ReadCommitted(0, 10)
	require.NoError(t, err)
	require.Equal(t, "{\"source\": \"one\"}", records[0].Metadata)
}

func TestEventIDLookupRejectsAnAppendRace(t *testing.T) {
	ch, tm, _, _ := newDiskBackedTransactionHandler(t)
	ctx := NewClientContext("", 0)
	require.Contains(t, ch.HandleCommand("CREATE topic=event-race partitions=1 min_in_sync_replicas=1", ctx), "OK ")
	p, err := tm.GetTopic("event-race").GetPartition(0)
	require.NoError(t, err)
	event := types.Message{EventID: "event-1", Key: "key", Payload: "payload", ProducerID: "tx-producer"}
	offset, response := ch.checkTransactionPublishEvent(t.Context(), "event-race", 0, event)
	require.Nil(t, offset)
	require.Empty(t, response)

	// A different writer wins after the coordinator checked the ID. When the
	// losing transaction already reserved a sequence, it must abort rather
	// than silently continue with an unfilled sequence.
	require.Contains(t, ch.HandleCommand("PUBLISH topic=event-race partition=0 acks=all producerId=winner event_id=event-1 key=key message=payload", ctx), "last_offset")
	event.TransactionalID = "loser"
	result, response := resolvePublishEvent(t.Context(), p, &event, false)
	require.Nil(t, result)
	require.Equal(t, "ERROR: event_id_already_committed offset=0", response)
	require.Equal(t, []string{"payload"}, readCommittedPayloads(t, tm, "event-race"))
}

func TestPublishEventDoesNotResetProducerSequence(t *testing.T) {
	ch, tm, _, _ := newDiskBackedTransactionHandler(t)
	ctx := NewClientContext("", 0)
	require.Contains(t, ch.HandleCommand("CREATE topic=sequence-event partitions=1 idempotent=true min_in_sync_replicas=1", ctx), "OK ")
	const first = "PUBLISH topic=sequence-event partition=0 producerId=same acks=all seqNum=1 message=first"
	firstAck := ch.HandleCommand(first, ctx)
	require.Contains(t, firstAck, "\"last_offset\":0")
	require.Contains(t, ch.HandleCommand("PUBLISH topic=sequence-event partition=0 producerId=same acks=all event_id=middle message=middle", ctx), "\"last_offset\":1")
	require.JSONEq(t, firstAck, ch.HandleCommand(first, ctx))
	require.Contains(t, ch.HandleCommand("PUBLISH topic=sequence-event partition=0 producerId=same acks=all seqNum=2 message=second", ctx), "\"last_offset\":2")
	require.Contains(t, ch.HandleCommand("PUBLISH topic=sequence-event partition=0 producerId=same acks=all seqNum=3 message=literal event_id=body-only", ctx), "\"last_offset\":3")
	require.Equal(t, []string{"first", "middle", "second", "literal event_id=body-only"}, readCommittedPayloads(t, tm, "sequence-event"))
}

func TestPublishEventReusesAbortedIdentityBehindOpenTransaction(t *testing.T) {
	ch, tm, _, _ := newDiskBackedTransactionHandler(t)
	ctx := NewClientContext("", 0)
	require.Contains(t, ch.HandleCommand("CREATE topic=abort-event partitions=1 min_in_sync_replicas=1", ctx), "OK ")
	begin := func(id string) string {
		producer, epoch := initTransactionSession(t, ch, ctx, id)
		args := fmt.Sprintf("transactional_id=%s producerId=%s epoch=%s", id, producer, epoch)
		require.Contains(t, ch.HandleCommand("BEGIN_TXN "+args, ctx), "OK ")
		return args
	}
	blocker := begin("blocker")
	require.Contains(t, ch.HandleCommand("TXN_PUBLISH "+blocker+" topic=abort-event partition=0 seqNum=1 message=blocker", ctx), "appended=true")
	aborted := begin("aborted")
	require.Contains(t, ch.HandleCommand("TXN_PUBLISH "+aborted+" topic=abort-event partition=0 seqNum=1 event_id=reusable message=aborted", ctx), "appended=true")
	require.Contains(t, ch.HandleCommand("END_TXN "+aborted+" result=abort", ctx), "state=aborted")
	require.Empty(t, readCommittedPayloads(t, tm, "abort-event"))
	require.Contains(t, ch.HandleCommand("PUBLISH topic=abort-event partition=0 producerId=replacement acks=all event_id=reusable message=replacement", ctx), "last_offset")
	require.Contains(t, ch.HandleCommand("END_TXN "+blocker+" result=abort", ctx), "state=aborted")
	require.Equal(t, []string{"replacement"}, readCommittedPayloads(t, tm, "abort-event"))
}
