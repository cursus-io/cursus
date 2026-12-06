package sdk

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type eventBatchWireStep struct {
	command  wire.Command
	epoch    int
	decision string
	reply    string
}

func scriptedBatchStore(t *testing.T, script []eventBatchWireStep) *EventStore {
	t.Helper()
	var requests atomic.Int32
	var transactionalID string
	addr := startObservationRoutingServer(t, func(conn *wire.Connection, request wire.Frame) error {
		i := int(requests.Add(1)) - 1
		if i >= len(script) {
			t.Errorf("unexpected transaction command %s after the script completed", request.Command)
			return nil
		}
		step := script[i]
		payload, err := wire.DecodeCommandPayload(request.Payload)
		if err != nil {
			t.Errorf("decode command %d: %v", i, err)
			return err
		}
		assert.Equal(t, step.command, request.Command, "request %d", i)
		id := payload.Fields["transactional_id"]
		if i == 0 {
			assert.NotEmpty(t, id)
			transactionalID = id
		}
		assert.Equal(t, transactionalID, id, "request %d must keep the store's transactional ID", i)
		reply := step.reply
		if request.Command == wire.CommandInitProducerID {
			if reply != "" {
				reply = fmt.Sprintf("OK transactional_id=%s producerId=producer epoch=%d", id, step.epoch)
			}
		} else {
			assert.Equal(t, strconv.Itoa(step.epoch), payload.Fields["epoch"], "request %d", i)
		}
		if request.Command == wire.CommandEndTxn {
			assert.Equal(t, step.decision, payload.Fields["result"], "request %d", i)
		}
		if reply == "" {
			return nil // Drop the reply after receiving the request.
		}
		return writeWireTestResponse(conn, request, reply)
	})
	t.Cleanup(func() {
		assert.EqualValues(t, len(script), requests.Load(), "transaction command count")
	})
	store := NewEventStore(addr, "events", "batch-test")
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	return store
}

func TestEventStoreBatchKeepsUnknownCommitEpochUntilResolved(t *testing.T) {
	for _, result := range []struct {
		name        string
		reply       string
		nextVersion uint64
	}{
		{name: "committed", reply: "OK state=committed", nextVersion: 1},
		{name: "aborted by broker", reply: "ERROR: transaction_aborted"},
	} {
		t.Run(result.name, func(t *testing.T) {
			store := scriptedBatchStore(t, []eventBatchWireStep{
				{wire.CommandInitProducerID, 1, "", "OK"},
				{wire.CommandBeginTxn, 1, "", "OK"},
				{wire.CommandTxnAppendStream, 1, "", "OK"},
				{wire.CommandEndTxn, 1, "commit", ""},
				{wire.CommandEndTxn, 1, "commit", ""},
				{wire.CommandEndTxn, 1, "commit", ""},
				{wire.CommandEndTxn, 1, "commit", ""},
				{wire.CommandEndTxn, 1, "commit", result.reply},
				{wire.CommandInitProducerID, 2, "", "OK"},
				{wire.CommandBeginTxn, 2, "", "OK"},
				{wire.CommandTxnAppendStream, 2, "", "OK"},
				{wire.CommandEndTxn, 2, "commit", "OK state=committed"},
			})
			events := []Event{{Type: "add", Payload: "event"}}
			var initial *TransactionCommitUnknownError
			err := store.AppendBatch("account", 0, events)
			require.ErrorAs(t, err, &initial)
			require.EqualValues(t, 1, initial.Session.Epoch)
			var stillPending *TransactionCommitUnknownError
			err = store.AppendBatch("account", result.nextVersion, events)
			require.ErrorAs(t, err, &stillPending)
			require.Equal(t, initial.Session, stillPending.Session)
			require.NoError(t, store.AppendBatch("account", result.nextVersion, events))
		})
	}
}

func TestEventStoreBatchKeepsIdentityAcrossLostInitAndAbortReplies(t *testing.T) {
	store := scriptedBatchStore(t, []eventBatchWireStep{
		{wire.CommandInitProducerID, 1, "", ""},
		{wire.CommandInitProducerID, 2, "", "OK"},
		{wire.CommandBeginTxn, 2, "", ""},
		{wire.CommandEndTxn, 2, "abort", ""},
		{wire.CommandEndTxn, 2, "abort", "OK state=aborted"},
		{wire.CommandInitProducerID, 3, "", "OK"},
		{wire.CommandBeginTxn, 3, "", "OK"},
		{wire.CommandTxnAppendStream, 3, "", "OK"},
		{wire.CommandEndTxn, 3, "commit", "OK state=committed"},
	})
	events := []Event{{Type: "add", Payload: "event"}}
	require.Error(t, store.AppendBatch("account", 0, events))
	require.Error(t, store.AppendBatch("account", 0, events))
	require.NoError(t, store.AppendBatch("account", 0, events))
}
