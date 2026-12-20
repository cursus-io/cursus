package e2e

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/cursus-io/cursus/util"
)

// BrokerClient wraps low-level broker communication
type BrokerClient struct {
	addrs         []string
	conn          net.Conn
	wire          *wire.Connection
	mu            sync.Mutex
	requestMu     sync.Mutex
	nextRequestID uint64
	closed        bool
	topic         string
	consumerGroup string
	memberID      string // consumerID + uuid
	generation    int
}

// ConsumerGroupStatus represents consumer group metadata
type ConsumerGroupStatus struct {
	GroupName      string       `json:"group_name"`
	TopicName      string       `json:"topic_name"`
	State          string       `json:"state"`
	Generation     int          `json:"generation"`
	MemberCount    int          `json:"member_count"`
	PartitionCount int          `json:"partition_count"`
	Members        []MemberInfo `json:"members"`
	LastRebalance  time.Time    `json:"last_rebalance"`
}

type MemberInfo struct {
	MemberID      string    `json:"member_id"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
	Assignments   []int     `json:"assignments"`
}

func NewBrokerClient(addrs []string) *BrokerClient {
	return &BrokerClient{
		addrs: addrs,
	}
}

// GetMemberID returns the consumer member ID
func (bc *BrokerClient) GetMemberID() string {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return bc.memberID
}

func (bc *BrokerClient) SetMemberID(id string) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	bc.memberID = id
}

// GetGeneration returns the consumer generation
func (bc *BrokerClient) GetGeneration() int {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return bc.generation
}

func (bc *BrokerClient) GetSyncInfo() (string, int) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return bc.memberID, bc.generation
}

func (bc *BrokerClient) connect() error {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	if bc.conn != nil && !bc.closed {
		return nil
	}

	if bc.conn != nil {
		_ = bc.conn.Close()
		bc.conn = nil
		bc.wire = nil
	}

	var lastErr error
	for _, addr := range bc.addrs {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			connection, handshakeErr := wire.ClientHandshake(conn, []wire.Compression{wire.CompressionNone})
			if handshakeErr != nil {
				_ = conn.Close()
				lastErr = handshakeErr
				continue
			}
			_ = conn.SetDeadline(time.Time{})
			bc.conn = conn
			bc.wire = connection
			bc.closed = false
			return nil
		}
		lastErr = err
	}

	return fmt.Errorf("failed to connect to any broker in %v: %w", bc.addrs, lastErr)
}

func (bc *BrokerClient) rotateAddrs() {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if len(bc.addrs) > 1 {
		first := bc.addrs[0]
		bc.addrs = append(bc.addrs[1:], first)
	}
}

func (bc *BrokerClient) Close() {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	if bc.conn != nil {
		if err := bc.conn.Close(); err != nil {
			util.Debug("failed to close connection: %v", err)
		}
		bc.conn = nil
		bc.wire = nil
	}
	bc.closed = true
}

func (bc *BrokerClient) SendCommand(cmdTopic, cmdPayload string, readTimeout time.Duration) (string, error) {
	_ = cmdTopic
	bc.requestMu.Lock()
	defer bc.requestMu.Unlock()
	const maxRetries = 5
	const coordinatorLoadingTimeout = 30 * time.Second
	var lastErr error
	loadingDeadline := time.Now().Add(coordinatorLoadingTimeout)
	loading := false

	for i := 0; i <= maxRetries || loading && time.Now().Before(loadingDeadline); i++ {
		loading = false
		if err := bc.connect(); err != nil {
			lastErr = err
			bc.rotateAddrs()
			time.Sleep(500 * time.Millisecond)
			continue
		}

		bc.mu.Lock()
		conn := bc.conn
		bc.mu.Unlock()

		if conn == nil {
			lastErr = fmt.Errorf("connection is nil")
			continue
		}

		command, requestID, err := bc.writeWireCommand(cmdPayload)
		if err != nil {
			bc.closeInternal()
			lastErr = err
			bc.rotateAddrs()

			if isIdempotent(cmdPayload) {
				util.Debug("Write error on idempotent command, retrying: %v", err)
				continue
			}

			return "", fmt.Errorf("write failed (possible duplicate if retried): %w", err)
		}

		if err := conn.SetReadDeadline(time.Now().Add(readTimeout)); err != nil {
			bc.closeInternal()
			return "", err
		}

		respBuf, err := bc.readWirePayload(command, requestID)
		if err != nil {
			var brokerErr *wire.BrokerError
			if errors.As(err, &brokerErr) {
				if redirectAddr, ok := notCoordinatorAddr(brokerErr); ok {
					bc.closeInternal()
					bc.preferAddr(redirectAddr)
					lastErr = err
					loading = isConsumerCoordinatorCommand(command)
					if loading && !time.Now().Before(loadingDeadline) {
						return "", fmt.Errorf("coordinator routing timeout: %w", err)
					}
					util.Debug("Coordinator moved to %s, retrying (attempt=%d)", redirectAddr, i+1)
					time.Sleep(500 * time.Millisecond)
					continue
				}
				if brokerErr.Code == "NOT_AUTHORIZED_FOR_PARTITION" {
					bc.closeInternal()
					bc.rotateAddrs()
					lastErr = err
					util.Debug("Not authorized for partition, rotating and retrying (%d/%d)", i, maxRetries)
					time.Sleep(time.Second)
					continue
				}
				if shouldRetryBrokerError(cmdPayload, brokerErr) {
					delay := 100 * time.Millisecond
					if isConsumerCoordinatorCommand(command) {
						delay = min(delay<<min(i, 5), 2*time.Second)
					}
					// A loading response is an explicit rejection on a live
					// connection. Retrying the same coordinator avoids wasting
					// the bounded attempts on needless redirect round trips.
					if isConsumerCoordinatorCommand(command) && (brokerErr.Code == "consumer_metadata_recovering" || brokerErr.Code == "coordinator_not_available") {
						// Continue safe read-only requests or explicitly rejected,
						// membership-fenced requests within the bounded recovery
						// budget; do not extend ambiguous transport retries.
						loading = true
						if !time.Now().Before(loadingDeadline) {
							return "", fmt.Errorf("coordinator loading timeout: %w", err)
						}
						delay = min(delay, time.Until(loadingDeadline))
						if brokerErr.Code == "consumer_metadata_recovering" {
							_ = conn.SetReadDeadline(time.Time{})
						} else {
							bc.closeInternal()
							bc.rotateAddrs()
						}
					} else {
						bc.closeInternal()
						bc.rotateAddrs()
					}
					lastErr = err
					util.Debug("Retryable broker error, retrying (attempt=%d): %v", i+1, err)
					time.Sleep(delay)
					continue
				}
				return "", err
			}
			bc.closeInternal()
			lastErr = err
			bc.rotateAddrs()

			if isIdempotent(cmdPayload) {
				util.Debug("Read error on idempotent command, retrying: %v", err)
				continue
			}

			return "", fmt.Errorf("write succeeded but read failed (possible duplicate if retried): %w", err)
		}
		_ = conn.SetReadDeadline(time.Time{})

		return strings.TrimSpace(string(respBuf)), nil
	}
	return "", fmt.Errorf("command failed after retries: %w", lastErr)
}

func isConsumerCoordinatorCommand(command wire.Command) bool {
	switch command {
	case wire.CommandJoinGroup, wire.CommandSyncGroup, wire.CommandCommitOffset, wire.CommandFetchOffset, wire.CommandGroupStatus, wire.CommandSendOffsetsToTxn, wire.CommandHeartbeat:
		return true
	default:
		return false
	}
}

func shouldRetryBrokerError(cmdPayload string, brokerErr *wire.BrokerError) bool {
	if brokerErr == nil || !brokerErr.Retryable {
		return false
	}
	if isIdempotent(cmdPayload) {
		return true
	}

	command, _, err := wire.ParseCommandText(cmdPayload)
	if err != nil {
		return false
	}
	switch command {
	case wire.CommandSendOffsetsToTxn:
		// Group readiness/transaction-owner admission is checked before
		// AddOffsets and its replicated mutation. A staging or sync failure
		// after that boundary must remain terminal to this retry.
		return (brokerErr.Code == "consumer_metadata_recovering" || brokerErr.Code == "coordinator_not_available") &&
			brokerErr.Fields["reason"] == ""
	case wire.CommandCommitOffset, wire.CommandSyncGroup, wire.CommandHeartbeat:
		// The same membership/generation and, for commits, monotonic offset
		// permit a retry after explicit coordinator unavailability.
		return brokerErr.Code == "consumer_metadata_recovering" || brokerErr.Code == "coordinator_not_available"
	case wire.CommandJoinGroup:
	default:
		return false
	}
	// JOIN_GROUP appends a random suffix before persisting the member, so an
	// ambiguous transport failure must never be replayed. These explicit
	// responses are emitted before member creation. A coordinator error carrying
	// a reason can originate from the durable AddConsumer step and stays fenced.
	return brokerErr.Code == "topic_materialization_pending" ||
		(brokerErr.Code == "consumer_metadata_recovering" && brokerErr.Fields["reason"] == "") ||
		(brokerErr.Code == "coordinator_not_available" && brokerErr.Fields["reason"] == "")
}

func notCoordinatorAddr(brokerErr *wire.BrokerError) (string, bool) {
	if brokerErr == nil || brokerErr.Code != "NOT_COORDINATOR" {
		return "", false
	}
	host, port := brokerErr.Fields["host"], brokerErr.Fields["port"]
	if host == "" || port == "" {
		return "", false
	}
	return net.JoinHostPort(host, port), true
}

func (bc *BrokerClient) preferAddr(addr string) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	next := []string{addr}
	for _, existing := range bc.addrs {
		if existing != addr {
			next = append(next, existing)
		}
	}
	bc.addrs = next
}

func (bc *BrokerClient) closeInternal() {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.conn != nil {
		_ = bc.conn.Close()
		bc.conn = nil
		bc.wire = nil
	}
	bc.wire = nil
}

func (bc *BrokerClient) writeWireCommand(commandText string) (wire.Command, uint64, error) {
	command, request, err := wire.ParseCommandText(commandText)
	if err != nil {
		return wire.CommandUnknown, 0, err
	}
	payload, err := wire.EncodeCommandPayload(request)
	if err != nil {
		return wire.CommandUnknown, 0, err
	}
	bc.mu.Lock()
	connection := bc.wire
	bc.nextRequestID++
	requestID := bc.nextRequestID
	bc.mu.Unlock()
	if connection == nil {
		return wire.CommandUnknown, 0, fmt.Errorf("wire v2 connection is not available")
	}
	if err := connection.WriteFrame(wire.Frame{
		Kind: wire.KindRequest, Command: command, RequestID: requestID, Payload: payload,
	}); err != nil {
		return wire.CommandUnknown, 0, err
	}
	return command, requestID, nil
}

func (bc *BrokerClient) readWirePayload(command wire.Command, requestID uint64) ([]byte, error) {
	bc.mu.Lock()
	connection := bc.wire
	bc.mu.Unlock()
	if connection == nil {
		return nil, fmt.Errorf("wire v2 connection is not available")
	}
	response, err := connection.ReadFrame()
	if err != nil {
		return nil, err
	}
	if response.Command != command || response.RequestID != requestID ||
		(response.Kind != wire.KindResponse && response.Kind != wire.KindStream) {
		return nil, fmt.Errorf(
			"wire v2 response correlation mismatch: request=%d/%s response=%d/%s",
			requestID, command, response.RequestID, response.Command,
		)
	}
	if response.Status == wire.StatusError {
		payload, err := wire.DecodeError(response.Payload)
		if err != nil {
			return nil, err
		}
		return nil, wire.NewBrokerError(payload)
	}
	if response.Status != wire.StatusOK && response.Status != wire.StatusStreamEnd {
		return nil, fmt.Errorf("unexpected Wire v2 response status %d", response.Status)
	}
	return response.Payload, nil
}

func sendOneWayWireCommand(address, commandText string) error {
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	connection, err := wire.ClientHandshake(conn, []wire.Compression{wire.CompressionNone})
	if err != nil {
		return err
	}
	command, request, err := wire.ParseCommandText(commandText)
	if err != nil {
		return err
	}
	payload, err := wire.EncodeCommandPayload(request)
	if err != nil {
		return err
	}
	return connection.WriteFrame(wire.Frame{
		Kind: wire.KindRequest, Command: command, RequestID: 1, Payload: payload,
	})
}

func isIdempotent(payload string) bool {
	command, request, err := wire.ParseCommandText(payload)
	if err != nil {
		return false
	}
	switch command {
	case wire.CommandDescribe, wire.CommandList, wire.CommandListCluster,
		wire.CommandListGroups, wire.CommandListOffsets, wire.CommandFetchOffset,
		wire.CommandGroupStatus, wire.CommandHelp, wire.CommandConsume:
		return true
	case wire.CommandCreate:
		// The idempotent field configures producer semantics for the topic; it is
		// not an idempotency key for CREATE. Replaying the same definition patch is
		// a no-op (or a deterministic conflict), so every CREATE payload is safe.
		return true
	case wire.CommandCommitOffset:
		// The identical absolute offset is a no-op under the same member
		// and generation. Ownership changes or a newer committed offset
		// are fenced by the server, including after an ambiguous timeout.
		generation, generationErr := strconv.ParseUint(request.Fields["generation"], 10, 64)
		_, offsetErr := strconv.ParseUint(request.Fields["offset"], 10, 64)
		_, partitionErr := strconv.ParseUint(request.Fields["partition"], 10, 64)
		return generationErr == nil && generation > 0 && offsetErr == nil && partitionErr == nil &&
			request.Fields["member"] != "" && request.Fields["group"] != "" && request.Fields["topic"] != "" && request.Fields["ownership"] == ""
	case wire.CommandHeartbeat:
		// Repeating this same heartbeat only refreshes an existing member's
		// session. A replaced generation or member is still rejected.
		generation, err := strconv.ParseUint(request.Fields["generation"], 10, 64)
		return err == nil && generation > 0 && request.Fields["member"] != "" &&
			request.Fields["group"] != "" && request.Fields["topic"] != "" && request.Fields["protocol"] == ""
	case wire.CommandPublish:
		return strings.EqualFold(request.Fields["isIdempotent"], "true")
	default:
		return false
	}
}

// executeCommand is a simplified wrapper for commands expected to return OK.
func (bc *BrokerClient) executeCommand(topic, payload string) error {
	resp, err := bc.SendCommand(topic, payload, 2*time.Second)
	if err != nil {
		return err
	}
	if !isSuccessfulResponse(resp) {
		return fmt.Errorf("unexpected broker response: %s", resp)
	}
	return nil
}

func isSuccessfulResponse(response string) bool {
	trimmed := strings.TrimSpace(response)
	if trimmed == "OK" || strings.HasPrefix(trimmed, "OK ") {
		return true
	}
	var envelope struct {
		Status string `json:"status"`
	}
	return json.Unmarshal([]byte(trimmed), &envelope) == nil && envelope.Status == "OK"
}
