package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/sdk/internal/transport"
	"github.com/google/uuid"
)

// Event represents a domain event to be appended to a stream.
type Event struct {
	Type          string // e.g., "OrderCreated"
	SchemaVersion uint32 // default 1
	Payload       string // serialized event data
	Metadata      string // optional JSON metadata
}

// StreamEvent is an event read from a stream, with version and offset.
// StreamEvent metadata is populated from the broker batch wire format.
type StreamEvent struct {
	Version       uint64
	Offset        uint64
	Type          string
	SchemaVersion uint32
	Payload       string
	Metadata      string
}

// Snapshot holds a stored aggregate snapshot.
type Snapshot struct {
	Version uint64 `json:"version"`
	Payload string `json:"payload"`
}

// StreamData is the result of reading a stream.
type StreamData struct {
	Snapshot *Snapshot
	Events   []StreamEvent
}

// AppendResult is returned after successfully appending an event.
type AppendResult struct {
	Version   uint64
	Offset    uint64
	Partition int
}

// EventStore provides event sourcing operations against a Cursus broker.
type EventStore struct {
	topic          string
	producerID     string
	bootstrapAddr  string
	addr           string
	requestMu      sync.Mutex
	mu             sync.Mutex
	conn           net.Conn
	requestTimeout time.Duration
	client         *ConsumerClient

	batchMu      sync.Mutex
	batchID      string
	batchClient  *ConsumerClient
	pendingBatch *eventBatchDecision
}

// eventBatchDecision retains the original session while its outcome is unknown.
type eventBatchDecision struct {
	producer *TransactionalProducer
	commit   bool
}

// NewEventStore creates an EventStore for the given topic.
func NewEventStore(addr, topic, producerID string) *EventStore {
	return &EventStore{
		topic:          topic,
		producerID:     producerID,
		bootstrapAddr:  addr,
		addr:           addr,
		requestTimeout: defaultSDKRequestTimeout,
	}
}

// NewEventStoreWithTimeout creates an EventStore with a bounded default for
// every dial, write, and response read. Use the Context methods for an earlier
// caller deadline or cancellation.
func NewEventStoreWithTimeout(addr, topic, producerID string, requestTimeout time.Duration) (*EventStore, error) {
	if requestTimeout <= 0 {
		return nil, fmt.Errorf("event store request timeout must be positive")
	}
	es := NewEventStore(addr, topic, producerID)
	es.requestTimeout = requestTimeout
	return es, nil
}

// NewEventStoreWithClient uses the configured Wire transport, including TLS
// and authentication, for event-store requests and batch transactions.
func NewEventStoreWithClient(addr, topic, producerID string, client *ConsumerClient, timeout time.Duration) (*EventStore, error) {
	if client == nil {
		return nil, fmt.Errorf("event store client is required")
	}
	store, err := NewEventStoreWithTimeout(addr, topic, producerID, timeout)
	if err != nil {
		return nil, err
	}
	store.client = client
	return store, nil
}

func (es *EventStore) dial(ctx context.Context, addr string) (net.Conn, error) {
	if es.client != nil {
		return es.client.ConnectContext(ctx, addr)
	}
	return transport.Dial(ctx, addr, transport.DialConfig{
		DialTimeout: 5 * time.Second, HandshakeTimeout: 5 * time.Second, Compression: "none",
	})
}

// getConn returns an existing or new TCP connection.
func (es *EventStore) getConn(ctx context.Context) (net.Conn, error) {
	if err := validateSDKTopicName(es.topic); err != nil {
		return nil, err
	}

	es.mu.Lock()
	if es.conn != nil {
		c := es.conn
		es.mu.Unlock()
		return c, nil
	}
	es.mu.Unlock()

	addr := es.addr
	conn, err := es.dial(ctx, addr)
	if err != nil && addr != es.bootstrapAddr && ctx.Err() == nil {
		conn, err = es.dial(ctx, es.bootstrapAddr)
		if err == nil {
			es.addr = es.bootstrapAddr
			addr = es.bootstrapAddr
		}
	}
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", addr, err)
	}

	es.mu.Lock()
	if es.conn != nil {
		// Another goroutine connected while we were dialing.
		existing := es.conn
		es.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	es.conn = conn
	es.mu.Unlock()
	return conn, nil
}

// resetConn closes and clears the connection (for retry).
func (es *EventStore) resetConn() {
	es.mu.Lock()
	defer es.mu.Unlock()
	if es.conn != nil {
		_ = es.conn.Close()
		es.conn = nil
	}
}

const eventStoreMaxLeaderRedirects = 3

func eventStoreNotLeaderError(response string) (*BrokerError, bool) {
	brokerErr, ok := ParseBrokerError(response)
	return brokerErr, ok && strings.EqualFold(brokerErr.Code, "NOT_LEADER")
}

// followLeader handles only an explicit broker rejection. A lost response to a
// mutating command is never retried because its outcome may be committed.
func (es *EventStore) followLeader(err error) bool {
	var brokerErr *BrokerError
	if !errors.As(err, &brokerErr) || !brokerErr.Retryable || !strings.EqualFold(brokerErr.Code, "NOT_LEADER") {
		return false
	}
	es.resetConn()
	if leader := brokerErr.Fields["leader"]; leader != "" {
		if _, _, splitErr := net.SplitHostPort(leader); splitErr == nil {
			es.addr = leader
		}
	}
	return true
}

func (es *EventStore) retryReadConnection(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var netErr net.Error
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, net.ErrClosed) && !errors.As(err, &netErr) {
		return false
	}
	es.resetConn()
	return true
}

func (es *EventStore) sendCommandContext(ctx context.Context, cmd string) (string, error) {
	return es.sendCommandContextWithOutcome(ctx, cmd, "")
}

func (es *EventStore) sendCommandContextWithOutcome(ctx context.Context, cmd, unknownOperation string) (string, error) {
	es.requestMu.Lock()
	defer es.requestMu.Unlock()
	requestCtx, cancel := boundedRequestContext(ctx, es.requestTimeout)
	defer cancel()

	var lastErr error
	for redirect := 0; redirect <= eventStoreMaxLeaderRedirects; redirect++ {
		resp, err := es.sendCommandOnce(requestCtx, cmd, unknownOperation)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if redirect == eventStoreMaxLeaderRedirects || !es.followLeader(err) {
			return "", err
		}
	}
	return "", lastErr
}

func (es *EventStore) sendCommandOnce(ctx context.Context, cmd, unknownOperation string) (string, error) {
	conn, err := es.getConn(ctx)
	if err != nil {
		return "", err
	}
	cleanup, err := bindConnectionToContext(ctx, conn)
	if err != nil {
		es.resetConn()
		return "", err
	}
	defer cleanup()
	if err := WriteWithLength(conn, []byte(cmd)); err != nil {
		es.resetConn()
		return "", fmt.Errorf("write: %w", err)
	}
	resp, err := ReadWithLength(conn)
	if err != nil {
		es.resetConn()
		var brokerErr *BrokerError
		if errors.As(err, &brokerErr) {
			return "", brokerErr
		}
		cause := err
		if ctx.Err() != nil {
			cause = ctx.Err()
		}
		if unknownOperation != "" {
			return "", &RequestOutcomeUnknownError{Operation: unknownOperation, Cause: cause}
		}
		return "", fmt.Errorf("read: %w", cause)
	}
	if brokerErr, ok := eventStoreNotLeaderError(string(resp)); ok {
		return "", brokerErr
	}
	return string(resp), nil
}

// CreateTopic creates an event-sourcing-enabled topic if it doesn't exist.
func (es *EventStore) CreateTopic(partitions int) error {
	return es.CreateTopicContext(context.Background(), partitions)
}

func (es *EventStore) CreateTopicContext(ctx context.Context, partitions int) error {
	resp, err := es.sendCommandContext(ctx, fmt.Sprintf("CREATE topic=%s partitions=%d event_sourcing=true cleanup_policy=delete", es.topic, partitions))
	if err != nil {
		return err
	}
	respStr := strings.TrimSpace(resp)
	if !strings.HasPrefix(respStr, "OK") {
		return fmt.Errorf("unexpected create response: %s", respStr)
	}
	return nil
}

// Append appends an event to an aggregate stream with optimistic concurrency.
// expectedVersion is the current version of the aggregate (0 for new aggregates).
func (es *EventStore) Append(key string, expectedVersion uint64, event *Event) (*AppendResult, error) {
	return es.AppendContext(context.Background(), key, expectedVersion, event)
}

func (es *EventStore) AppendContext(ctx context.Context, key string, expectedVersion uint64, event *Event) (*AppendResult, error) {
	sv := event.SchemaVersion
	if sv == 0 {
		sv = 1
	}

	nextVersion := expectedVersion + 1
	cmd := fmt.Sprintf("APPEND_STREAM topic=%s key=%s version=%d event_type=%s schema_version=%d producerId=%s",
		es.topic, key, nextVersion, event.Type, sv, es.producerID)
	if event.Metadata != "" {
		cmd += fmt.Sprintf(" metadata=%s", event.Metadata)
	}
	cmd += fmt.Sprintf(" message=%s", event.Payload)

	resp, err := es.sendCommandContextWithOutcome(ctx, cmd, "append event")
	if err != nil {
		return nil, err
	}

	result, err := parseAppendResponse(resp)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// parseAppendResponse parses "OK version=N offset=N partition=N" into AppendResult.
func parseAppendResponse(resp string) (*AppendResult, error) {
	respStr := strings.TrimSpace(resp)
	if !strings.HasPrefix(respStr, "OK") {
		return nil, fmt.Errorf("unexpected append response: %s", respStr)
	}

	result := &AppendResult{}
	hasVersion := false
	hasOffset := false
	hasPartition := false
	for _, p := range strings.Fields(respStr) {
		kv := strings.SplitN(p, "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "version":
			v, err := strconv.ParseUint(kv[1], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid append version in response: %s", respStr)
			}
			result.Version = v
			hasVersion = true
		case "offset":
			o, err := strconv.ParseUint(kv[1], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid append offset in response: %s", respStr)
			}
			result.Offset = o
			hasOffset = true
		case "partition":
			partition, err := strconv.Atoi(kv[1])
			if err != nil {
				return nil, fmt.Errorf("invalid append partition in response: %s", respStr)
			}
			result.Partition = partition
			hasPartition = true
		}
	}
	if !hasVersion || !hasOffset || !hasPartition {
		return nil, fmt.Errorf("missing append fields in response: %s", respStr)
	}
	return result, nil
}

// ReadStream reads all events for an aggregate, automatically using snapshots.
func (es *EventStore) ReadStream(key string) (*StreamData, error) {
	return es.ReadStreamContext(context.Background(), key)
}

// AppendBatch adds consecutive events to one aggregate and exposes them with
// a single commit. expectedVersion is the version before the first event.
// Batches on one store share a transaction ID and execute serially. An
// unconfirmed decision must be resolved on its original session before the
// store can initialize the next batch. After an unknown commit, callers can
// reconcile the error's session and read the stream before retrying the write.
func (es *EventStore) AppendBatch(key string, expectedVersion uint64, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	if uint64(len(events)) > ^uint64(0)-expectedVersion {
		return fmt.Errorf("stream version exhausted")
	}

	es.batchMu.Lock()
	defer es.batchMu.Unlock()

	if pending := es.pendingBatch; pending != nil {
		if err := es.finishBatch(*pending); err != nil && es.pendingBatch != nil {
			return err
		}
	}
	producer, err := es.initBatch()
	if err != nil {
		return err
	}
	if err := producer.Begin(); err != nil {
		return errors.Join(err, es.finishBatch(eventBatchDecision{producer: producer}))
	}
	for i, event := range events {
		sequence := uint64(i) + 1
		err := producer.AppendStream(es.topic, key, expectedVersion+sequence, Message{
			SeqNum: sequence, Payload: event.Payload, EventType: event.Type,
			SchemaVersion: event.SchemaVersion, Metadata: event.Metadata,
		})
		if err != nil {
			return errors.Join(err, es.finishBatch(eventBatchDecision{producer: producer}))
		}
	}
	return es.finishBatch(eventBatchDecision{producer: producer, commit: true})
}

// initBatch runs with batchMu held. Cursus requires a new epoch for each
// transaction, including the next transaction after a successful abort.
func (es *EventStore) initBatch() (*TransactionalProducer, error) {
	if es.batchClient == nil {
		client := es.client
		if client == nil {
			config := NewDefaultConsumerConfig()
			config.BrokerAddrs = []string{es.bootstrapAddr}
			config.RequestTimeoutMS = int(es.requestTimeout / time.Millisecond)
			var err error
			client, err = NewConsumerClient(config)
			if err != nil {
				return nil, err
			}
		}
		es.batchClient = client
	}
	if es.batchID == "" {
		// Keep the identity even if the initial broker reply is lost.
		es.batchID = "stream-batch-" + uuid.NewString()
	}
	return es.batchClient.NewTransactionalProducer(es.batchID)
}

// finishBatch runs with batchMu held. A commit attempt can only be retried
// with the same decision and producer epoch.
func (es *EventStore) finishBatch(decision eventBatchDecision) error {
	var err error
	if decision.commit {
		err = decision.producer.commitWithRetry()
	} else {
		err = decision.producer.Abort()
	}
	if err == nil {
		es.pendingBatch = nil
		return nil
	}
	if decision.commit {
		var brokerErr *BrokerError
		if errors.As(err, &brokerErr) && strings.EqualFold(brokerErr.Code, "transaction_aborted") {
			es.pendingBatch = nil
			return brokerErr
		}
		var unknown *TransactionCommitUnknownError
		if !errors.As(err, &unknown) {
			err = &TransactionCommitUnknownError{Session: decision.producer.Session(), Cause: err}
		}
	}
	es.pendingBatch = &decision
	return err
}

func (es *EventStore) ReadStreamContext(ctx context.Context, key string) (*StreamData, error) {
	return es.ReadStreamFromContext(ctx, key, 0)
}

// ReadStreamFrom reads events starting from a specific version.
// If fromVersion is 0, the broker auto-resolves using snapshots.
func (es *EventStore) ReadStreamFrom(key string, fromVersion uint64) (*StreamData, error) {
	return es.ReadStreamFromContext(context.Background(), key, fromVersion)
}

func (es *EventStore) ReadStreamFromContext(ctx context.Context, key string, fromVersion uint64) (*StreamData, error) {
	es.requestMu.Lock()
	defer es.requestMu.Unlock()
	requestCtx, cancel := boundedRequestContext(ctx, es.requestTimeout)
	defer cancel()

	var lastErr error
	for redirect := 0; redirect <= eventStoreMaxLeaderRedirects; redirect++ {
		result, err := es.readStreamFromOnce(requestCtx, key, fromVersion)
		if err == nil {
			return result, nil
		}
		lastErr = err
		if redirect == eventStoreMaxLeaderRedirects || (!es.followLeader(err) && !es.retryReadConnection(requestCtx, err)) {
			return nil, err
		}
	}
	return nil, lastErr
}

func (es *EventStore) readStreamFromOnce(ctx context.Context, key string, fromVersion uint64) (*StreamData, error) {
	conn, err := es.getConn(ctx)
	if err != nil {
		return nil, err
	}
	cleanup, err := bindConnectionToContext(ctx, conn)
	if err != nil {
		es.resetConn()
		return nil, err
	}
	defer cleanup()

	result := &StreamData{}
	nextFrom := fromVersion
	var throughVersion *uint64
	var replayIdentity string
	for page := 0; page < 1_000_000; page++ {
		cmd := fmt.Sprintf("READ_STREAM topic=%s key=%s max_events=256 max_bytes=%d", es.topic, key, 8<<20)
		if nextFrom > 0 {
			cmd += fmt.Sprintf(" from_version=%d", nextFrom)
		}
		if throughVersion != nil {
			cmd += fmt.Sprintf(" through_version=%d", *throughVersion)
		}
		if replayIdentity != "" {
			cmd += " replay_identity=" + replayIdentity
		}
		if err := WriteWithLength(conn, []byte(cmd)); err != nil {
			es.resetConn()
			return nil, fmt.Errorf("write stream page: %w", err)
		}

		envData, err := ReadWithLength(conn)
		if err != nil {
			es.resetConn()
			return nil, fmt.Errorf("read envelope: %w", err)
		}
		if brokerErr, ok := eventStoreNotLeaderError(string(envData)); ok {
			return nil, brokerErr
		}
		if strings.HasPrefix(string(envData), "ERROR:") {
			return nil, fmt.Errorf("broker: %s", strings.TrimSpace(string(envData)))
		}
		var envelope struct {
			Status         string    `json:"status"`
			Error          string    `json:"error"`
			Snapshot       *Snapshot `json:"snapshot"`
			Count          int       `json:"count"`
			StreamVersion  *uint64   `json:"stream_version"`
			ReplayIdentity string    `json:"replay_identity"`
			HasMore        bool      `json:"has_more"`
			NextVersion    uint64    `json:"next_version"`
		}
		if err := json.Unmarshal(envData, &envelope); err != nil {
			return nil, fmt.Errorf("unmarshal envelope: %w", err)
		}
		if envelope.Status == "ERROR" {
			if envelope.Error == "" {
				envelope.Error = "read stream failed"
			}
			if brokerErr, ok := eventStoreNotLeaderError("ERROR: " + envelope.Error); ok {
				return nil, brokerErr
			}
			return nil, fmt.Errorf("broker: %s", envelope.Error)
		}
		if envelope.Status != "OK" {
			return nil, fmt.Errorf("unexpected read stream status: %s", envelope.Status)
		}

		batchData, err := ReadWithLength(conn)
		if err != nil {
			es.resetConn()
			return nil, fmt.Errorf("read batch: %w", err)
		}
		msgs, _, _, err := DecodeBatchMessages(batchData)
		if err != nil {
			return nil, fmt.Errorf("decode batch: %w", err)
		}
		if len(msgs) != envelope.Count {
			return nil, fmt.Errorf("stream page count mismatch: envelope=%d batch=%d", envelope.Count, len(msgs))
		}
		lastVersion := max(nextFrom, 1) - 1
		if page == 0 {
			throughVersion = envelope.StreamVersion
			replayIdentity = envelope.ReplayIdentity
			result.Snapshot = envelope.Snapshot
			if result.Snapshot != nil {
				lastVersion = max(lastVersion, result.Snapshot.Version)
			}
		} else if envelope.Snapshot != nil || (replayIdentity != "" && replayIdentity != envelope.ReplayIdentity) ||
			(throughVersion != nil && (envelope.StreamVersion == nil || *throughVersion != *envelope.StreamVersion)) {
			return nil, fmt.Errorf("stream replay boundary changed at version %d", nextFrom)
		}
		for _, m := range msgs {
			if m.AggregateVersion <= lastVersion || m.AggregateVersion-lastVersion != 1 ||
				(throughVersion != nil && m.AggregateVersion > *throughVersion) {
				return nil, fmt.Errorf("noncontiguous stream replay after version %d: got=%d", lastVersion, m.AggregateVersion)
			}
			lastVersion = m.AggregateVersion
			result.Events = append(result.Events, StreamEvent{
				Version: m.AggregateVersion, Offset: m.Offset, Type: m.EventType,
				SchemaVersion: m.SchemaVersion, Payload: m.Payload, Metadata: m.Metadata,
			})
		}
		if !envelope.HasMore {
			if throughVersion != nil && lastVersion < *throughVersion {
				return nil, fmt.Errorf("incomplete stream replay: missing versions %d through %d", lastVersion+1, *throughVersion)
			}
			return result, nil
		}
		if envelope.NextVersion == 0 || envelope.NextVersion <= nextFrom || len(msgs) == 0 || envelope.NextVersion != msgs[len(msgs)-1].AggregateVersion+1 {
			return nil, fmt.Errorf("stream page cursor did not advance: current=%d next=%d count=%d", nextFrom, envelope.NextVersion, len(msgs))
		}
		nextFrom = envelope.NextVersion
	}
	return nil, fmt.Errorf("stream page limit exceeded")
}

// SaveSnapshot saves a snapshot for an aggregate at the given version.
func (es *EventStore) SaveSnapshot(key string, version uint64, payload string) error {
	return es.SaveSnapshotContext(context.Background(), key, version, payload)
}

func (es *EventStore) SaveSnapshotContext(ctx context.Context, key string, version uint64, payload string) error {
	cmd := fmt.Sprintf("SAVE_SNAPSHOT topic=%s key=%s version=%d message=%s",
		es.topic, key, version, payload)

	resp, err := es.sendCommandContext(ctx, cmd)
	if err != nil {
		return err
	}
	respStr := strings.TrimSpace(resp)
	if !strings.HasPrefix(respStr, "OK") {
		return fmt.Errorf("unexpected save snapshot response: %s", respStr)
	}
	return nil
}

// ReadSnapshot reads the latest snapshot for an aggregate.
func (es *EventStore) ReadSnapshot(key string) (*Snapshot, error) {
	return es.ReadSnapshotContext(context.Background(), key)
}

func (es *EventStore) ReadSnapshotContext(ctx context.Context, key string) (*Snapshot, error) {
	resp, err := es.sendCommandContext(ctx, fmt.Sprintf("READ_SNAPSHOT topic=%s key=%s", es.topic, key))
	if err != nil {
		return nil, err
	}
	respStr := strings.TrimSpace(resp)
	snapshotJSON, ok, err := parseSnapshotResponse(respStr)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}

	var snap Snapshot
	if err := json.Unmarshal([]byte(snapshotJSON), &snap); err != nil {
		return nil, fmt.Errorf("unmarshal snapshot: %w", err)
	}
	return &snap, nil
}

// StreamVersion returns the current version of an aggregate stream.
func (es *EventStore) StreamVersion(key string) (uint64, error) {
	return es.StreamVersionContext(context.Background(), key)
}

func (es *EventStore) StreamVersionContext(ctx context.Context, key string) (uint64, error) {
	resp, err := es.sendCommandContext(ctx, fmt.Sprintf("STREAM_VERSION topic=%s key=%s", es.topic, key))
	if err != nil {
		return 0, err
	}
	respStr := strings.TrimSpace(resp)
	return parseStreamVersionResponse(respStr)
}

func parseSnapshotResponse(respStr string) (string, bool, error) {
	if respStr == "OK snapshot=null" {
		return "", false, nil
	}
	if strings.HasPrefix(respStr, "OK snapshot=") {
		return strings.TrimPrefix(respStr, "OK snapshot="), true, nil
	}
	return "", false, fmt.Errorf("unexpected snapshot response: %s", respStr)
}

func parseStreamVersionResponse(respStr string) (uint64, error) {
	if !strings.HasPrefix(respStr, "OK") {
		return 0, fmt.Errorf("unexpected version response: %s", respStr)
	}
	for _, part := range strings.Fields(respStr) {
		if strings.HasPrefix(part, "version=") {
			v, err := strconv.ParseUint(strings.TrimPrefix(part, "version="), 10, 64)
			if err != nil {
				return 0, fmt.Errorf("parse version: %w", err)
			}
			return v, nil
		}
	}
	return 0, fmt.Errorf("missing version in response: %s", respStr)
}

// Close closes the underlying connection.
func (es *EventStore) Close() error {
	es.requestMu.Lock()
	defer es.requestMu.Unlock()

	es.mu.Lock()
	defer es.mu.Unlock()
	if es.conn != nil {
		err := es.conn.Close()
		es.conn = nil
		return err
	}
	return nil
}
