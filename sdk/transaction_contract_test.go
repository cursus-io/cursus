package sdk

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

type transactionDeadlineConn struct {
	net.Conn
	deadline time.Time
}

func (c *transactionDeadlineConn) SetDeadline(deadline time.Time) error {
	c.deadline = deadline
	return c.Conn.SetDeadline(deadline)
}

func TestEndTransactionWaitsForBrokerCommitBudget(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	t.Cleanup(func() { _ = server.Close() })
	tracked := &transactionDeadlineConn{Conn: client}
	serverDone := make(chan error, 1)
	go func() {
		connection, request, _, err := acceptWireTestRequest(server)
		if err != nil {
			serverDone <- err
			return
		}
		serverDone <- writeWireTestResponse(connection, request, "OK transactional_id=tx-1 state=committed")
	}()
	framed, err := openWireConnection(tracked, 1000, "none")
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	_, err = executeTransactionCommand(framed, "END_TXN transactional_id=tx-1 producerId=p-1 epoch=2 result=commit")
	if err != nil {
		t.Fatal(err)
	}
	if budget := tracked.deadline.Sub(started); budget < 29*time.Second || budget > 31*time.Second {
		t.Fatalf("END_TXN deadline must cover the broker request budget, got %s", budget)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}

func TestExecuteTransactionCommandPreservesStructuredBrokerError(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	t.Cleanup(func() { _ = server.Close() })

	serverDone := make(chan error, 1)
	go func() {
		connection, request, command, err := acceptWireTestRequest(server)
		if err != nil {
			serverDone <- err
			return
		}
		if command != "END_TXN transactional_id=tx-1 producerId=p-1 epoch=2 result=commit" {
			serverDone <- errors.New("unexpected transaction command: " + command)
			return
		}
		serverDone <- writeWireTestResponse(connection, request, "ERROR: producer_fenced class=fencing retryable=false current_epoch=3 requested_epoch=2")
	}()

	framed, err := openWireConnection(client, 1000, "none")
	if err != nil {
		t.Fatal(err)
	}
	_, err = executeTransactionCommand(framed, "END_TXN transactional_id=tx-1 producerId=p-1 epoch=2 result=commit")
	var brokerErr *BrokerError
	if !errors.As(err, &brokerErr) {
		t.Fatalf("expected typed BrokerError, got %T: %v", err, err)
	}
	if brokerErr.Code != "producer_fenced" || brokerErr.Class != ErrorClassFencing || brokerErr.Retryable {
		t.Fatalf("unexpected broker error: %+v", brokerErr)
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}

func TestExecuteTransactionCommandRequiresExactOKToken(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	t.Cleanup(func() { _ = server.Close() })

	serverDone := make(chan error, 1)
	go func() {
		connection, request, _, err := acceptWireTestRequest(server)
		if err != nil {
			serverDone <- err
			return
		}
		serverDone <- writeWireTestResponse(connection, request, "OKAY state=committed")
	}()

	framed, err := openWireConnection(client, 1000, "none")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTransactionCommand(framed, "TXN_STATUS transactional_id=tx-1"); err == nil {
		t.Fatal("broad OK prefix was accepted")
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
}

func TestBuildSendOffsetsToTransactionCommandSortsPartitions(t *testing.T) {
	cmd, err := buildSendOffsetsToTransactionCommand(
		"tx-1", "producer-1", "orders", "workers", "member-1", 4, 2,
		map[int]uint64{10: 90, 2: 30, 0: 11},
	)
	if err != nil {
		t.Fatal(err)
	}
	expected := "SEND_OFFSETS_TO_TXN transactional_id=tx-1 producerId=producer-1 epoch=2 topic=orders group=workers member=member-1 generation=4 offsets=P0:11,P2:30,P10:90"
	if cmd != expected {
		t.Fatalf("command mismatch\nwant: %s\n got: %s", expected, cmd)
	}
}

func TestBuildSendOffsetsToTransactionCommandRejectsUnsafeInputs(t *testing.T) {
	tests := []struct {
		name    string
		txnID   string
		group   string
		offsets map[int]uint64
	}{
		{name: "empty offsets", txnID: "tx-1", group: "workers", offsets: map[int]uint64{}},
		{name: "negative partition", txnID: "tx-1", group: "workers", offsets: map[int]uint64{-1: 1}},
		{name: "whitespace identifier", txnID: "tx 1", group: "workers", offsets: map[int]uint64{0: 1}},
		{name: "whitespace group", txnID: "tx-1", group: "worker pool", offsets: map[int]uint64{0: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := buildSendOffsetsToTransactionCommand(test.txnID, "producer-1", "orders", test.group, "member-1", 1, 0, test.offsets)
			if err == nil {
				t.Fatal("unsafe input was accepted")
			}
		})
	}
}

func TestParseTransactionStatus(t *testing.T) {
	status, err := parseTransactionStatus("OK transactional_id=tx-1 state=committed messages=2 offsets=3")
	if err != nil {
		t.Fatal(err)
	}
	if status.TransactionalID != "tx-1" || status.State != "committed" || status.Messages != 2 || status.Offsets != 3 {
		t.Fatalf("unexpected status: %+v", status)
	}

	for _, response := range []string{
		"OK transactional_id=tx-1 messages=2 offsets=3",
		"OK transactional_id=tx-1 state=committed messages=-1 offsets=3",
		"OK transactional_id=tx-1 state=committed messages=two offsets=3",
		"OKAY transactional_id=tx-1 state=committed messages=2 offsets=3",
	} {
		if _, err := parseTransactionStatus(response); err == nil {
			t.Fatalf("invalid status accepted: %s", response)
		}
	}
}

func TestTransactionValidationStopsBeforeDial(t *testing.T) {
	client := &ConsumerClient{config: &ConsumerConfig{}}
	if _, err := client.InitProducerID("bad id"); err == nil || !strings.Contains(err.Error(), "whitespace") {
		t.Fatalf("unexpected transactional ID validation: %v", err)
	}
	if err := client.TransactionalPublish("tx-1", "orders", -2, Message{ProducerID: "p-1", SeqNum: 1, Payload: "payload"}); err == nil {
		t.Fatal("partition below the auto-assignment sentinel was accepted")
	}
	if err := client.TransactionalPublish("tx-1", "orders", -1, Message{ProducerID: "p-1", SeqNum: 1, Payload: "payload"}); err == nil || strings.Contains(err.Error(), "partition") {
		t.Fatalf("auto-assignment partition sentinel was rejected before dial: %v", err)
	}
	if err := client.TransactionalPublish("tx-1", "orders", 0, Message{ProducerID: "p-1", SeqNum: 0, Payload: "payload"}); err == nil {
		t.Fatal("zero sequence was accepted")
	}
}

func TestTransactionalOffsetStagingRetriesSameIdentityDuringRecovery(t *testing.T) {
	addr, commands := startSDKCommandServer(t, "ERROR: consumer_metadata_recovering", "OK transactional_id=tx staged_offsets=1")
	consumer := newGroupContractConsumer(t, addr)
	if err := consumer.client.SendOffsetsToTransaction("tx", "p", "events", "workers", "worker", 1, 2, map[int]uint64{0: 7}); err != nil {
		t.Fatal(err)
	}
	first, second := requireSDKCommand(t, commands), requireSDKCommand(t, commands)
	if first != second {
		t.Fatalf("offset staging identity changed: %q then %q", first, second)
	}
}

func TestTransactionalOffsetStagingDoesNotRetryAmbiguousMutation(t *testing.T) {
	command := "SEND_OFFSETS_TO_TXN transactional_id=tx producerId=p epoch=2 group=workers member=worker generation=1 offsets=P0:7"
	for _, code := range []string{"consumer_metadata_recovering", "coordinator_not_available"} {
		if retryTxnOffsetAdmission(command, &BrokerError{Code: code, Retryable: true, Fields: map[string]string{"reason": "ambiguous append"}}) {
			t.Fatalf("ambiguous offset staging must not retry: %s", code)
		}
	}
	if retryTxnOffsetAdmission("END_TXN transactional_id=tx", &BrokerError{Code: "consumer_metadata_recovering", Retryable: true}) {
		t.Fatal("a transaction decision must not use the staging retry")
	}
}
