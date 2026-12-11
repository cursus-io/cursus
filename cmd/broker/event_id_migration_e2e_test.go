package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/sdk"
	"github.com/stretchr/testify/require"
)

const migrationEventTopic = "migration-events"

func startMigrationBroker(t *testing.T, root string) (int, *exec.Cmd) {
	t.Helper()
	port, health := reserveBrokerTestPorts(t)
	process, output := startBrokerRestartChild(t, root, port, health)
	waitForBrokerReady(t, health, output)
	return port, process
}

func migrationEvents(t *testing.T, port int) []sdk.AdminMessage {
	t.Helper()
	cfg := sdk.NewDefaultAdminConfig()
	cfg.BrokerAddrs = []string{fmt.Sprintf("127.0.0.1:%d", port)}
	client, err := sdk.NewAdminClient(cfg)
	require.NoError(t, err)
	page, err := client.BrowseMessages(t.Context(), sdk.BrowseRequest{
		Topic: migrationEventTopic, Partition: 0, MaxRecords: 25, MaxBytes: 4096,
	})
	require.NoError(t, err)
	require.False(t, page.HasMore)
	return page.Messages
}

func beginMigrationTransaction(t *testing.T, port int, id string) *sdk.TransactionalProducer {
	t.Helper()
	cfg := sdk.NewDefaultConsumerConfig()
	cfg.Topic = migrationEventTopic
	cfg.GroupID = "migration-test"
	cfg.BrokerAddrs = []string{fmt.Sprintf("127.0.0.1:%d", port)}
	client, err := sdk.NewConsumerClient(cfg)
	require.NoError(t, err)
	producer, err := client.NewTransactionalProducer(id)
	require.NoError(t, err)
	require.NoError(t, producer.Begin())
	return producer
}

func migrationPublishEvent(record sdk.AdminMessage) string {
	return fmt.Sprintf("PUBLISH topic=%s partition=0 producerId=migrator acks=all event_id=%s key=%s event_type=%s metadata_b64=%s message=%s",
		migrationEventTopic, record.EventID, record.Key, record.EventType, base64.RawURLEncoding.EncodeToString([]byte(record.Metadata)), record.Payload)
}

func migrationAck(t *testing.T, port int, record sdk.AdminMessage) types.AckResponse {
	t.Helper()
	reply := brokerCommand(t, port, migrationPublishEvent(record))
	var ack types.AckResponse
	require.NoError(t, json.Unmarshal([]byte(reply), &ack), reply)
	require.Equal(t, "OK", ack.Status)
	return ack
}

func TestEventIDMigrationAcrossBrokerRestart(t *testing.T) {
	const transactionID = "application-tx"
	source, _ := startMigrationBroker(t, t.TempDir())
	require.Contains(t, brokerCommand(t, source, "CREATE topic="+migrationEventTopic+" partitions=1 min_in_sync_replicas=1"), "OK")
	event := sdk.Message{Key: "logical-key", EventID: "stable-event-259", Payload: "single business effect", EventType: "message=paid", Metadata: "{\"source\": \"contains message=value and topic=other\"}", SeqNum: 1}
	original := beginMigrationTransaction(t, source, transactionID)
	require.NoError(t, original.Publish(migrationEventTopic, 0, event))
	require.Contains(t, brokerCommand(t, source, migrationPublishEvent(sdk.AdminMessage{EventID: event.EventID, Key: event.Key, Payload: event.Payload, EventType: event.EventType, Metadata: event.Metadata})), "event_id_pending")
	require.NoError(t, original.Publish(migrationEventTopic, 0, event), "retry of the owning open transaction")
	require.NoError(t, original.Commit())
	export := migrationEvents(t, source)
	require.Len(t, export, 1)
	require.Equal(t, event.EventID, export[0].EventID)
	require.Equal(t, event.Metadata, export[0].Metadata)

	targetRoot := t.TempDir()
	target, process := startMigrationBroker(t, targetRoot)
	require.Contains(t, brokerCommand(t, target, "CREATE topic="+migrationEventTopic+" partitions=1 min_in_sync_replicas=1"), "OK")
	migrationAck(t, target, sdk.AdminMessage{EventID: "earlier-destination-record", Key: "other", Payload: "filler"})
	copied := migrationAck(t, target, export[0])
	require.NotEqual(t, export[0].Offset, copied.LastOffset)
	withoutAck := strings.Replace(migrationPublishEvent(export[0]), "acks=all", "acks=0", 1)
	require.Contains(t, brokerCommand(t, target, withoutAck), "invalid_acks")
	require.NoError(t, process.Process.Kill())
	require.Error(t, process.Wait())
	target, _ = startMigrationBroker(t, targetRoot)

	require.Contains(t, brokerCommand(t, target, "TXN_STATUS transactional_id="+transactionID), "transaction_not_found")
	require.Equal(t, copied.LastOffset, migrationAck(t, target, export[0]).LastOffset)
	require.Contains(t, brokerCommand(t, target, migrationPublishEvent(sdk.AdminMessage{EventID: event.EventID, Key: event.Key, Payload: "changed payload", EventType: event.EventType, Metadata: event.Metadata})), "event_id_conflict")

	retry := beginMigrationTransaction(t, target, transactionID)
	require.NoError(t, retry.Publish(migrationEventTopic, 0, event))
	require.NoError(t, retry.Publish(migrationEventTopic, 0, event))
	require.NoError(t, retry.Commit())
	got := migrationEvents(t, target)
	require.Len(t, got, 2)
	require.Equal(t, event.EventID, got[1].EventID)
	require.Equal(t, event.Payload, got[1].Payload)
	require.Equal(t, event.Metadata, got[1].Metadata)
	require.Equal(t, event.EventType, got[1].EventType)

	// Recording a duplicate receipt must not consume the first broker sequence
	// of the next new event in a mixed transaction.
	mixed := beginMigrationTransaction(t, target, "mixed-transaction")
	require.NoError(t, mixed.Publish(migrationEventTopic, 0, event))
	require.NoError(t, mixed.Publish(migrationEventTopic, 0, sdk.Message{
		EventID: "new-after-duplicate", Key: "logical-key", Payload: "new value", SeqNum: 2,
	}))
	require.NoError(t, mixed.Commit())
	got = migrationEvents(t, target)
	require.Len(t, got, 3)
	require.Equal(t, "new-after-duplicate", got[2].EventID)

	rejected := beginMigrationTransaction(t, target, "reject-then-abort")
	changed := event
	changed.Payload = "same ID, different business event"
	require.ErrorContains(t, rejected.Publish(migrationEventTopic, 0, changed), "event_id_conflict")
	aborted := sdk.Message{EventID: "reusable-after-abort", Key: "other", Payload: "aborted value", SeqNum: 1}
	require.NoError(t, rejected.Publish(migrationEventTopic, 0, aborted))
	require.NoError(t, rejected.Abort())
	newOwner := beginMigrationTransaction(t, target, "after-abort")
	require.NoError(t, newOwner.Publish(migrationEventTopic, 0, aborted))
	require.NoError(t, newOwner.Commit())
	got = migrationEvents(t, target)
	require.Len(t, got, 4)
	require.Equal(t, aborted.EventID, got[3].EventID)
}
