package transaction

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/types"
)

const DefaultCoordinatorShardCount = 50

// CoordinatorShard maps a transactional ID to a stable logical coordinator
// shard. Shard ownership may move between brokers, but the mapping itself does
// not change with cluster membership.
func CoordinatorShard(transactionalID string) int {
	return CoordinatorShardForCount(transactionalID, DefaultCoordinatorShardCount)
}

// CoordinatorShardForCount maps a transactional ID using the cluster's
// immutable logical coordinator shard count.
func CoordinatorShardForCount(transactionalID string, shardCount int) int {
	if shardCount <= 0 {
		shardCount = DefaultCoordinatorShardCount
	}
	digest := sha256.Sum256([]byte(transactionalID))
	shard := binary.BigEndian.Uint64(digest[:8]) % uint64(shardCount)
	return int(shard) // #nosec G115 -- modulo guarantees shard is less than the positive int shardCount.
}

type State string

type Mode string

const (
	StateOpen          State = "open"
	StateCommitting    State = "committing"
	StatePrepareCommit State = "prepare_commit"
	StatePrepareAbort  State = "prepare_abort"
	StateCommitted     State = "committed"
	StateAborted       State = "aborted"

	ModeLegacy       Mode = "legacy"
	ModeProcessingV1 Mode = "transactional_processing_v1"
)

var ErrProducerReinitializationRequired = errors.New("producer reinitialization required")

type MessageOperation struct {
	Topic     string
	Partition int
	Message   types.Message
}

// StreamOperation is a transactional event-store append.  Its message is
// persisted as an unresolved partition record before the transaction decision
// and becomes an event-stream entry only when that decision commits.
type StreamOperation struct {
	Topic           string
	Partition       int
	Key             string
	ExpectedVersion uint64
	Message         types.Message
}

type OffsetOperation struct {
	Ownership         *protocol.CooperativeToken `json:"ownership,omitempty"`
	Topic             string
	Group             string
	Member            string
	Generation        int
	Partition         int
	Offset            uint64
	RegistrationEpoch uint64 `json:"registration_epoch,omitempty"`
}

type Participant struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
}

// RequestAssignment binds a client topic sequence to the partition sequence
// chosen by the broker. It makes a retry of an accepted transactional request
// reuse the original idempotent identity after coordinator recovery.
type RequestAssignment struct {
	Topic              string `json:"topic"`
	RequestedPartition int    `json:"requested_partition"`
	ClientSequence     uint64 `json:"client_sequence"`
	Partition          int    `json:"partition"`
	Sequence           uint64 `json:"sequence"`
	Fingerprint        string `json:"fingerprint"`
	Duplicate          bool   `json:"duplicate,omitempty"`
	ExistingOffset     uint64 `json:"existing_offset,omitempty"`
}

type Transaction struct {
	ID                        string
	Mode                      Mode
	Producer                  string
	Epoch                     int64
	CoordinatorEpoch          int64
	Revision                  uint64
	Ready                     bool
	Expired                   bool
	OffsetsMaterialized       bool
	OffsetReservationsPending bool
	State                     State
	Messages                  []MessageOperation
	Streams                   []StreamOperation
	Offsets                   []OffsetOperation
	Participants              []Participant
	SequenceByPartition       map[string]uint64
	RequestAssignments        map[string]RequestAssignment
	Deadline                  time.Time
	CreatedAt                 time.Time
	UpdatedAt                 time.Time
}

type Snapshot struct {
	ID                        string                       `json:"id"`
	Mode                      Mode                         `json:"mode,omitempty"`
	Producer                  string                       `json:"producer"`
	Epoch                     int64                        `json:"epoch"`
	CoordinatorEpoch          int64                        `json:"coordinator_epoch,omitempty"`
	Revision                  uint64                       `json:"revision,omitempty"`
	Ready                     bool                         `json:"ready,omitempty"`
	Expired                   bool                         `json:"expired,omitempty"`
	OffsetsMaterialized       bool                         `json:"offsets_materialized,omitempty"`
	OffsetReservationsPending bool                         `json:"offset_reservations_pending,omitempty"`
	State                     State                        `json:"state"`
	Messages                  []MessageOperation           `json:"messages,omitempty"`
	Streams                   []StreamOperation            `json:"streams,omitempty"`
	Offsets                   []OffsetOperation            `json:"offsets,omitempty"`
	Participants              []Participant                `json:"participants,omitempty"`
	SequenceByPartition       map[string]uint64            `json:"sequence_by_partition,omitempty"`
	RequestAssignments        map[string]RequestAssignment `json:"request_assignments,omitempty"`
	Deadline                  time.Time                    `json:"deadline,omitempty"`
	CreatedAt                 time.Time                    `json:"created_at"`
	UpdatedAt                 time.Time                    `json:"updated_at"`
}

type Manager struct {
	nextProducerEpoch   atomic.Uint64
	decisionGeneration  atomic.Uint64
	transactionCount    atomic.Int64
	shards              []managerShard
	expiration          time.Duration
	limits              Limits
	reservationMu       sync.Mutex
	streamReservations  map[streamReservationKey]string
	streamLocks         sync.Map // map[streamReservationKey]*sync.Mutex
	committedOffsetMu   sync.RWMutex
	committedOffsets    map[committedOffsetKey]uint64
	recoveryScanMu      sync.Mutex
	preparedShardCursor int
	timeoutShardCursor  int
}

type streamReservationKey struct {
	topic string
	key   string
}

// reserveStreamsLocked restores reservations represented by a durable
// transaction snapshot. Callers hold the transaction shard lock; this method
// serializes only the cross-transaction reservation map.
func (m *Manager) reserveStreamsLocked(tx *Transaction) {
	if tx == nil || tx.State == StateCommitted || tx.State == StateAborted || len(tx.Streams) == 0 {
		return
	}
	m.reservationMu.Lock()
	defer m.reservationMu.Unlock()
	for _, op := range tx.Streams {
		key := streamReservationKey{topic: op.Topic, key: op.Key}
		if owner, reserved := m.streamReservations[key]; reserved && owner != tx.ID {
			continue
		}
		m.streamReservations[key] = tx.ID
	}
}

// releaseStreamReservationsLocked releases every stream held by this
// transaction. The snapshot may already have cleared Streams on an abort, so
// removal is keyed by transactional ID rather than by the operation list.
func (m *Manager) releaseStreamReservationsLocked(tx *Transaction) {
	if tx == nil {
		return
	}
	m.reservationMu.Lock()
	defer m.reservationMu.Unlock()
	for reservation, owner := range m.streamReservations {
		if owner == tx.ID {
			delete(m.streamReservations, reservation)
		}
	}
}

// StreamReservation reports an in-flight transactional append for a stream.
// A normal APPEND_STREAM must not pass that append's expected-version check
// while the transaction remains unresolved.
func (m *Manager) StreamReservation(topic, key string) (string, bool) {
	m.reservationMu.Lock()
	defer m.reservationMu.Unlock()
	owner, ok := m.streamReservations[streamReservationKey{topic: topic, key: key}]
	return owner, ok
}

// WithStreamKeyLock serializes a normal append and a transactional reservation
// for one stream. Reservations themselves remain durable and long-lived; this
// short lock only closes the check-then-reserve/append race.
func (m *Manager) WithStreamKeyLock(topic, key string, fn func()) {
	reservation := streamReservationKey{topic: topic, key: key}
	value, _ := m.streamLocks.LoadOrStore(reservation, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()
	fn()
}

type committedOffsetKey struct {
	group             string
	topic             string
	partition         int
	registrationEpoch uint64
}

func NewManager() *Manager {
	return NewManagerWithExpiration(7 * 24 * time.Hour)
}

func NewManagerWithExpiration(expiration time.Duration) *Manager {
	return NewManagerWithExpirationAndShards(expiration, DefaultCoordinatorShardCount)
}

func NewManagerWithExpirationAndShards(expiration time.Duration, shardCount int) *Manager {
	return NewManagerWithLimits(expiration, shardCount, DefaultLimits())
}

func NewManagerWithLimits(expiration time.Duration, shardCount int, limits Limits) *Manager {
	if expiration <= 0 {
		expiration = 7 * 24 * time.Hour
	}
	if shardCount <= 0 {
		shardCount = DefaultCoordinatorShardCount
	}
	m := &Manager{shards: make([]managerShard, shardCount), expiration: expiration, limits: normalizeLimits(limits), streamReservations: make(map[streamReservationKey]string), committedOffsets: make(map[committedOffsetKey]uint64)}
	for i := range m.shards {
		m.shards[i] = newManagerShard(expiration)
	}
	return m
}

func (m *Manager) reserveTransactionSlot() error {
	for {
		current := m.transactionCount.Load()
		if current >= int64(m.limits.MaxTransactions) {
			return fmt.Errorf("transaction capacity exceeded: transactions=%d max_transactions=%d", current, m.limits.MaxTransactions)
		}
		if m.transactionCount.CompareAndSwap(current, current+1) {
			return nil
		}
	}
}

func (m *Manager) releaseTransactionSlot() {
	if m.transactionCount.Add(-1) < 0 {
		m.transactionCount.Store(0)
	}
}

func (m *Manager) PruneExpired(now time.Time) int {
	if m.expiration <= 0 {
		return 0
	}
	removed := 0
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		for len(s.expirations) > 0 && s.expirations[0].deadline.Before(now) {
			id := s.expirations[0].id
			tx := s.txns[id]
			if tx == nil || tx.Expired {
				s.remove(id)
				m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(tx))
				m.releaseTransactionSlot()
				removed++
				continue
			}
			if expireTransactionLocked(tx, now.Add(-m.expiration), now) {
				m.advanceDecisionGenerationLocked()
				s.reindex(tx)
				removed++
				continue
			}
			s.reindex(tx)
		}
		s.mu.Unlock()
	}
	return removed
}

func expireTransactionLocked(tx *Transaction, cutoff, now time.Time) bool {
	if tx == nil || tx.Expired || !tx.UpdatedAt.Before(cutoff) {
		return false
	}
	if tx.State != StateCommitted && tx.State != StateAborted {
		return false
	}
	if tx.OffsetReservationsPending {
		return false
	}
	if tx.State == StateCommitted && tx.Mode == ModeProcessingV1 && len(tx.Offsets) > 0 && !tx.OffsetsMaterialized {
		return false
	}
	tx.Messages = nil
	tx.Offsets = nil
	tx.Ready = false
	tx.Expired = true
	tx.Revision++
	tx.UpdatedAt = now
	return true
}

func (m *Manager) InitProducer(id string) (string, int64, error) {
	return m.InitProducerWithMode(id, ModeLegacy)
}

func (m *Manager) InitProducerWithMode(id string, mode Mode) (string, int64, error) {
	if id == "" {
		return "", 0, fmt.Errorf("missing transaction id")
	}

	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))
	now := time.Now()
	if mode == "" {
		mode = ModeLegacy
	}
	previous := s.txns[id]
	expireTransactionLocked(previous, now.Add(-m.expiration), now)

	producer := ""
	revision := uint64(1)
	if tx := previous; tx != nil {
		if tx.OffsetReservationsPending {
			return "", 0, fmt.Errorf("transaction %s offset reservations must be resolved before reinitializing producer", id)
		}
		if tx.Mode == ModeProcessingV1 && tx.State == StateOpen {
			return "", 0, fmt.Errorf("transaction %s must be aborted before reinitializing producer", id)
		}
		if tx.Mode == ModeProcessingV1 && tx.State == StateCommitted && len(tx.Offsets) > 0 && !tx.OffsetsMaterialized {
			return "", 0, fmt.Errorf("transaction %s offsets must be materialized before reinitializing producer", id)
		}
		if tx.State == StateCommitting || tx.State == StatePrepareCommit || tx.State == StatePrepareAbort {
			return "", 0, fmt.Errorf("transaction %s is committing; retry END_TXN before reinitializing producer", id)
		}
		if tx.Producer != "" {
			producer = tx.Producer
		}
		revision = tx.Revision + 1
	}
	if producer == "" {
		var err error
		producer, err = newProducerID()
		if err != nil {
			return "", 0, err
		}
	}
	if previous == nil {
		if err := m.reserveTransactionSlot(); err != nil {
			return "", 0, err
		}
	}
	epoch, err := m.allocateProducerEpoch()
	if err != nil {
		if previous == nil {
			m.releaseTransactionSlot()
		}
		return "", 0, err
	}

	s.put(&Transaction{
		ID:               id,
		Mode:             mode,
		Producer:         producer,
		Epoch:            epoch,
		CoordinatorEpoch: epoch,
		Revision:         revision,
		Ready:            true,
		State:            StateAborted,
		CreatedAt:        now,
		UpdatedAt:        now,
	})
	return producer, epoch, nil
}

// SetCoordinatorEpoch attaches the durable coordinator-shard epoch to a newly
// initialized v1 transaction before it is replicated.
func (m *Manager) SetCoordinatorEpoch(id string, epoch int64) error {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))
	tx, ok := s.txns[id]
	if !ok {
		return fmt.Errorf("transaction %s not found", id)
	}
	if tx.Mode != ModeProcessingV1 {
		return nil
	}
	if epoch <= 0 {
		return fmt.Errorf("invalid coordinator epoch %d", epoch)
	}
	tx.CoordinatorEpoch = epoch
	return nil
}

// ReconcileCoordinatorEpochs fences local v1 state after ownership of a shard
// changes in the replicated cluster registry. It deliberately leaves producer
// epochs and transaction revisions unchanged.
func (m *Manager) ReconcileCoordinatorEpochs(epochs map[int]int64, shardCount int) {
	for shardID, epoch := range epochs {
		if shardID < 0 || shardID >= len(m.shards) || epoch <= 0 {
			continue
		}
		s := &m.shards[shardID]
		s.mu.Lock()
		for id := range s.nonTerminal {
			if tx := s.txns[id]; tx != nil && tx.Mode == ModeProcessingV1 {
				before := transactionDecisionTuple(tx)
				tx.CoordinatorEpoch = epoch
				m.recordDecisionChangeLocked(s, id, before)
			}
		}
		s.mu.Unlock()
	}
}
func (m *Manager) Begin(id, producer string, epoch int64) error {
	return m.BeginWithDeadline(id, producer, epoch, time.Time{})
}

func (m *Manager) BeginWithDeadline(id, producer string, epoch int64, deadline time.Time) error {
	if id == "" {
		return fmt.Errorf("missing transaction id")
	}
	if producer == "" {
		return fmt.Errorf("missing transactional producer")
	}

	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))

	tx, ok := s.txns[id]
	if !ok || tx.Expired {
		return fmt.Errorf("transaction %s is not initialized; call INIT_PRODUCER_ID first", id)
	}
	if tx.Producer != "" && tx.Producer != producer {
		return fmt.Errorf("transaction owner mismatch transactional_id=%s producer=%s requested=%s", id, tx.Producer, producer)
	}
	if epoch < tx.Epoch {
		return fmt.Errorf("producer fenced transactional_id=%s current_epoch=%d requested_epoch=%d", id, tx.Epoch, epoch)
	}
	if epoch > tx.Epoch {
		return fmt.Errorf("producer epoch not initialized transactional_id=%s current_epoch=%d requested_epoch=%d", id, tx.Epoch, epoch)
	}
	if !tx.Ready {
		return fmt.Errorf("%w: transactional_id=%s epoch=%d", ErrProducerReinitializationRequired, id, epoch)
	}
	if tx.State != StateCommitted && tx.State != StateAborted {
		return fmt.Errorf("transaction %s is already active", id)
	}

	now := time.Now()
	s.put(&Transaction{
		ID:               id,
		Mode:             tx.Mode,
		Producer:         producer,
		Epoch:            epoch,
		CoordinatorEpoch: tx.CoordinatorEpoch,
		Revision:         tx.Revision + 1,
		Ready:            false,
		State:            StateOpen,
		Deadline:         deadline,
		CreatedAt:        now,
		UpdatedAt:        now,
	})
	return nil
}

func (m *Manager) AddParticipant(id, producer string, epoch int64, participant Participant, deadline time.Time) error {
	if participant.Topic == "" || participant.Partition < 0 {
		return fmt.Errorf("invalid transaction participant")
	}
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := activeLocked(s, id)
	if err != nil {
		return err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return err
	}
	if tx.Mode != ModeProcessingV1 {
		return fmt.Errorf("transaction %s does not use transactional processing v1", id)
	}
	for _, existing := range tx.Participants {
		if existing == participant {
			return nil
		}
	}
	if len(tx.Participants) >= m.limits.MaxRecords {
		return fmt.Errorf("transaction capacity exceeded: participants=%d max_transaction_records=%d", len(tx.Participants)+1, m.limits.MaxRecords)
	}
	if transactionDynamicBytes(tx.Messages, tx.Streams, tx.Offsets, append(tx.Participants, participant), tx.RequestAssignments) > m.limits.MaxBytes {
		return fmt.Errorf("transaction capacity exceeded: max_transaction_bytes=%d", m.limits.MaxBytes)
	}
	tx.Participants = append(tx.Participants, participant)
	if tx.Deadline.IsZero() && !deadline.IsZero() {
		tx.Deadline = deadline
	}
	tx.Revision++
	tx.UpdatedAt = time.Now()
	s.reindex(tx)
	return nil
}

func (m *Manager) AddMessage(id, producer string, epoch int64, op MessageOperation) error {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := activeLocked(s, id)
	if err != nil {
		return err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return err
	}
	if op.Message.ProducerID != "" && op.Message.SeqNum > 0 {
		for _, existing := range tx.Messages {
			if existing.Topic != op.Topic || existing.Partition != op.Partition ||
				existing.Message.ProducerID != op.Message.ProducerID || existing.Message.Epoch != op.Message.Epoch || existing.Message.SeqNum != op.Message.SeqNum {
				continue
			}
			if reflect.DeepEqual(existing, op) {
				return nil
			}
			return fmt.Errorf("transaction request conflicts with existing producer sequence topic=%s partition=%d seq_num=%d", op.Topic, op.Partition, op.Message.SeqNum)
		}
	}
	if transactionRecordCount(len(tx.Messages)+1, len(tx.Streams), len(tx.RequestAssignments)) > m.limits.MaxRecords {
		return fmt.Errorf("transaction capacity exceeded: records=%d max_transaction_records=%d", transactionRecordCount(len(tx.Messages)+1, len(tx.Streams), len(tx.RequestAssignments)), m.limits.MaxRecords)
	}
	if transactionDynamicBytes(append(tx.Messages, op), tx.Streams, tx.Offsets, tx.Participants, tx.RequestAssignments) > m.limits.MaxBytes {
		return fmt.Errorf("transaction capacity exceeded: max_transaction_bytes=%d", m.limits.MaxBytes)
	}
	tx.Messages = append(tx.Messages, op)
	tx.Revision++
	tx.UpdatedAt = time.Now()
	return nil
}

// FindRequestAssignment returns a durable broker assignment for an identical
// client request. A changed request using the same client topic sequence is
// rejected rather than being treated as a new publish.
func (m *Manager) FindRequestAssignment(id, producer string, epoch int64, topic string, requestedPartition int, clientSequence uint64, fingerprint string) (RequestAssignment, bool, error) {
	if topic == "" || requestedPartition < -1 || clientSequence == 0 || fingerprint == "" {
		return RequestAssignment{}, false, fmt.Errorf("invalid transaction request assignment")
	}
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := activeLocked(s, id)
	if err != nil {
		return RequestAssignment{}, false, err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return RequestAssignment{}, false, err
	}
	existing, ok := tx.RequestAssignments[transactionRequestKey(topic, requestedPartition, clientSequence)]
	if !ok {
		return RequestAssignment{}, false, nil
	}
	if existing.Fingerprint != fingerprint {
		return RequestAssignment{}, false, fmt.Errorf("transaction request conflicts with existing client sequence topic=%s seq_num=%d", topic, clientSequence)
	}
	return existing, true, nil
}

// ResolveRequestAssignment returns the existing broker assignment for an
// identical client request, or records a new assignment after the broker has
// selected the concrete partition.
func (m *Manager) ResolveRequestAssignment(id, producer string, epoch int64, topic string, requestedPartition int, clientSequence uint64, partition int, fingerprint string) (RequestAssignment, bool, error) {
	return m.resolveRequestAssignment(id, producer, epoch, topic, requestedPartition, clientSequence, partition, fingerprint, nil)
}

// ResolveDuplicateRequest records a committed event's result without consuming
// a producer sequence on the destination partition.
func (m *Manager) ResolveDuplicateRequest(id, producer string, epoch int64, topic string, partition int, clientSequence uint64, fingerprint string, offset uint64) (RequestAssignment, bool, error) {
	return m.resolveRequestAssignment(id, producer, epoch, topic, partition, clientSequence, partition, fingerprint, &offset)
}

func (m *Manager) resolveRequestAssignment(id, producer string, epoch int64, topic string, requestedPartition int, clientSequence uint64, partition int, fingerprint string, duplicateOffset *uint64) (RequestAssignment, bool, error) {
	if topic == "" || requestedPartition < -1 || clientSequence == 0 || partition < 0 || fingerprint == "" {
		return RequestAssignment{}, false, fmt.Errorf("invalid transaction request assignment")
	}
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := activeLocked(s, id)
	if err != nil {
		return RequestAssignment{}, false, err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return RequestAssignment{}, false, err
	}
	requestKey := transactionRequestKey(topic, requestedPartition, clientSequence)
	if existing, ok := tx.RequestAssignments[requestKey]; ok {
		if existing.Fingerprint != fingerprint {
			return RequestAssignment{}, false, fmt.Errorf("transaction request conflicts with existing client sequence topic=%s seq_num=%d", topic, clientSequence)
		}
		return existing, true, nil
	}
	partitionKey := fmt.Sprintf("%s:%d", topic, partition)
	nextSequence := tx.SequenceByPartition[partitionKey] + 1
	assignment := RequestAssignment{Topic: topic, RequestedPartition: requestedPartition, ClientSequence: clientSequence, Partition: partition, Sequence: nextSequence, Fingerprint: fingerprint}
	if duplicateOffset != nil {
		assignment.Duplicate = true
		assignment.ExistingOffset = *duplicateOffset
		assignment.Sequence = 0
	}
	if transactionRecordCount(len(tx.Messages), len(tx.Streams), len(tx.RequestAssignments)+1) > m.limits.MaxRecords {
		return RequestAssignment{}, false, fmt.Errorf("transaction capacity exceeded: records=%d max_transaction_records=%d", transactionRecordCount(len(tx.Messages), len(tx.Streams), len(tx.RequestAssignments)+1), m.limits.MaxRecords)
	}
	candidateAssignments := maps.Clone(tx.RequestAssignments)
	if candidateAssignments == nil {
		candidateAssignments = make(map[string]RequestAssignment, 1)
	}
	candidateAssignments[requestKey] = assignment
	if transactionDynamicBytes(tx.Messages, tx.Streams, tx.Offsets, tx.Participants, candidateAssignments) > m.limits.MaxBytes {
		return RequestAssignment{}, false, fmt.Errorf("transaction capacity exceeded: max_transaction_bytes=%d", m.limits.MaxBytes)
	}
	if tx.SequenceByPartition == nil {
		tx.SequenceByPartition = make(map[string]uint64)
	}
	if tx.RequestAssignments == nil {
		tx.RequestAssignments = make(map[string]RequestAssignment)
	}
	if !assignment.Duplicate {
		tx.SequenceByPartition[partitionKey] = nextSequence
	}
	tx.RequestAssignments[requestKey] = assignment
	tx.Revision++
	tx.UpdatedAt = time.Now()
	return assignment, false, nil
}

func transactionRequestKey(topic string, requestedPartition int, clientSequence uint64) string {
	return fmt.Sprintf("%d:%s:%d:%d", len(topic), topic, requestedPartition, clientSequence)
}

// AddStream reserves consecutive event-stream versions for an open transaction. The
// reservation is reconstructed from durable transaction snapshots after a
// restart, so a competing transaction cannot stage the same stream version.
func (m *Manager) AddStream(id, producer string, epoch int64, op StreamOperation) error {
	if op.Topic == "" || op.Key == "" || op.Partition < 0 || op.ExpectedVersion == 0 {
		return fmt.Errorf("invalid transactional stream operation")
	}
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := activeLocked(s, id)
	if err != nil {
		return err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return err
	}
	if tx.Mode != ModeProcessingV1 {
		return fmt.Errorf("transaction %s does not use transactional processing v1", id)
	}
	var stagedVersion uint64
	for _, existing := range tx.Streams {
		if existing.Topic != op.Topic || existing.Key != op.Key {
			continue
		}
		if existing.Partition == op.Partition && existing.ExpectedVersion == op.ExpectedVersion && reflect.DeepEqual(existing.Message, op.Message) {
			return nil
		}
		if existing.Partition != op.Partition {
			return fmt.Errorf("transaction %s changed stream partition topic=%s key=%s", id, op.Topic, op.Key)
		}
		stagedVersion = max(stagedVersion, existing.ExpectedVersion)
	}
	if stagedVersion != 0 && (op.ExpectedVersion <= stagedVersion || op.ExpectedVersion-stagedVersion != 1) {
		return fmt.Errorf("transaction %s stream versions must be contiguous after %d", id, stagedVersion)
	}
	if transactionRecordCount(len(tx.Messages), len(tx.Streams)+1, len(tx.RequestAssignments)) > m.limits.MaxRecords {
		return fmt.Errorf("transaction capacity exceeded: records=%d max_transaction_records=%d", transactionRecordCount(len(tx.Messages), len(tx.Streams)+1, len(tx.RequestAssignments)), m.limits.MaxRecords)
	}
	if transactionDynamicBytes(tx.Messages, append(tx.Streams, op), tx.Offsets, tx.Participants, tx.RequestAssignments) > m.limits.MaxBytes {
		return fmt.Errorf("transaction capacity exceeded: max_transaction_bytes=%d", m.limits.MaxBytes)
	}

	reservation := streamReservationKey{topic: op.Topic, key: op.Key}
	m.reservationMu.Lock()
	defer m.reservationMu.Unlock()
	if owner, reserved := m.streamReservations[reservation]; reserved && owner != id {
		return fmt.Errorf("stream version is reserved topic=%s key=%s transactional_id=%s", op.Topic, op.Key, owner)
	}
	m.streamReservations[reservation] = id
	tx.Streams = append(tx.Streams, op)
	tx.Revision++
	tx.UpdatedAt = time.Now()
	return nil
}

func (m *Manager) AddOffsets(id, producer string, epoch int64, offsets []OffsetOperation) error {
	if len(offsets) == 0 {
		return fmt.Errorf("no offsets supplied")
	}

	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := activeLocked(s, id)
	if err != nil {
		return err
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return err
	}
	scope := offsets[0]
	if len(tx.Offsets) > 0 {
		scope = tx.Offsets[0]
	}
	for _, op := range offsets {
		if (op.Ownership == nil) != (scope.Ownership == nil) || (op.Ownership != nil && (op.Ownership.Grant.Session != scope.Ownership.Grant.Session || op.Ownership.RegistrationEpoch != scope.Ownership.RegistrationEpoch)) {
			return fmt.Errorf("transaction cooperative ownership scope mismatch")
		}
		topicMismatch := op.Topic != scope.Topic && tx.Mode != ModeProcessingV1
		if topicMismatch || op.Group != scope.Group || op.Member != scope.Member || op.Generation != scope.Generation || op.RegistrationEpoch != scope.RegistrationEpoch {
			return fmt.Errorf(
				"transaction offset scope mismatch: expected topic=%s group=%s member=%s generation=%d registration_epoch=%d",
				scope.Topic, scope.Group, scope.Member, scope.Generation, scope.RegistrationEpoch,
			)
		}
	}

	candidateOffsets := cloneOffsetOperations(tx.Offsets)
	for _, op := range offsets {
		updated := false
		for i := range candidateOffsets {
			current := &candidateOffsets[i]
			if current.Topic != op.Topic || current.Group != op.Group || current.Partition != op.Partition {
				continue
			}
			if op.Offset < current.Offset {
				return fmt.Errorf(
					"transaction offset regression topic=%s group=%s partition=%d current=%d attempted=%d",
					op.Topic, op.Group, op.Partition, current.Offset, op.Offset,
				)
			}
			*current = op
			updated = true
			break
		}
		if !updated {
			candidateOffsets = append(candidateOffsets, op)
		}
	}
	candidate := *tx
	candidate.Offsets = candidateOffsets
	if err := m.validateTransactionLimits(&candidate); err != nil {
		return err
	}
	tx.Offsets = cloneOffsetOperations(candidateOffsets)
	tx.Revision++
	tx.UpdatedAt = time.Now()
	return nil
}

func (m *Manager) PrepareCommit(id, producer string, epoch int64) (*Transaction, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))

	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return nil, err
	}
	switch tx.State {
	case StateOpen:
		if tx.Mode == ModeProcessingV1 {
			tx.State = StatePrepareCommit
		} else {
			tx.State = StateCommitting
		}
		tx.Revision++
		tx.UpdatedAt = time.Now()
		s.reindex(tx)
		return clone(tx), nil
	case StateCommitting, StatePrepareCommit:
		return clone(tx), nil
	case StateCommitted:
		return clone(tx), nil
	case StateAborted:
		return nil, fmt.Errorf("transaction %s is aborted", id)
	default:
		return nil, fmt.Errorf("transaction %s is %s", id, tx.State)
	}
}

func (m *Manager) Commit(id string) error {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))

	tx, ok := s.txns[id]
	if !ok {
		return fmt.Errorf("transaction %s not found", id)
	}
	if tx.State != StateCommitting && tx.State != StatePrepareCommit {
		return fmt.Errorf("transaction %s is not prepared for commit", id)
	}
	tx.State = StateCommitted
	tx.Revision++
	tx.UpdatedAt = time.Now()
	s.reindex(tx)
	m.releaseStreamReservationsLocked(tx)
	m.indexCommittedOffsets(tx.Offsets)
	return nil
}

// MarkOffsetsMaterialized records that __consumer_offsets now contains the
// ordinary recovery snapshot, allowing staged offset payloads to be retired.
func (m *Manager) MarkOffsetsMaterialized(id string) error {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := s.txns[id]
	if tx == nil || tx.State != StateCommitted {
		return fmt.Errorf("transaction %s is not committed", id)
	}
	if tx.OffsetReservationsPending {
		return fmt.Errorf("transaction %s offset reservations must be resolved before materialization checkpoint", id)
	}
	if tx.OffsetsMaterialized {
		return nil
	}
	tx.OffsetsMaterialized = true
	tx.Offsets = nil
	tx.Revision++
	tx.UpdatedAt = time.Now()
	s.reindex(tx)
	return nil
}

func (m *Manager) PrepareAbort(id, producer string, epoch int64) (*Transaction, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))
	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return nil, err
	}
	switch tx.State {
	case StateOpen:
		tx.State = StatePrepareAbort
		tx.Revision++
		tx.UpdatedAt = time.Now()
		s.reindex(tx)
		return clone(tx), nil
	case StatePrepareAbort, StateAborted:
		return clone(tx), nil
	case StatePrepareCommit, StateCommitting, StateCommitted:
		return nil, fmt.Errorf("transaction %s cannot be aborted from state %s", id, tx.State)
	default:
		return nil, fmt.Errorf("transaction %s cannot be aborted from state %s", id, tx.State)
	}
}

func (m *Manager) Abort(id, producer string, epoch int64) error {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))

	tx, ok := s.txns[id]
	if !ok {
		return fmt.Errorf("transaction %s not found", id)
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return err
	}
	if tx.State == StateCommitted {
		return fmt.Errorf("transaction %s is already committed", id)
	}
	if tx.State == StateAborted {
		return nil
	}
	if tx.OffsetReservationsPending {
		return fmt.Errorf("transaction %s requires a durable abort decision and reservation cleanup", id)
	}
	if tx.State == StateCommitting || tx.State == StatePrepareCommit || tx.State == StatePrepareAbort {
		return fmt.Errorf("transaction %s cannot be aborted from state %s", id, tx.State)
	}
	tx.State = StateAborted
	tx.Messages = nil
	tx.Streams = nil
	tx.Offsets = nil
	tx.Revision++
	tx.UpdatedAt = time.Now()
	s.reindex(tx)
	m.releaseStreamReservationsLocked(tx)
	return nil
}

func (m *Manager) ValidateOwner(id, producer string, epoch int64) (*Transaction, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return nil, err
	}
	return clone(tx), nil
}
func (m *Manager) Status(id string) (*Transaction, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok || tx.Expired {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	return clone(tx), nil
}

func (m *Manager) Snapshot(id string) (*Snapshot, bool) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, ok := s.txns[id]
	if !ok {
		return nil, false
	}
	return snapshot(tx), true
}

func (m *Manager) TransactionDecision(id string, epoch int64) (string, bool) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok || tx.Expired || tx.Epoch != epoch {
		return "", false
	}
	return string(tx.State), true
}

func (m *Manager) TransactionDecisionWithCoordinatorEpoch(id string, epoch int64) (string, int64, bool) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok || tx.Expired || tx.Epoch != epoch {
		return "", 0, false
	}
	if tx.Mode != ModeProcessingV1 {
		return string(tx.State), 0, true
	}
	return string(tx.State), tx.CoordinatorEpoch, true
}

func (m *Manager) BuildCommittedSnapshot(id string) (*Snapshot, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	switch tx.State {
	case StateCommitted:
		return snapshot(tx), nil
	case StateCommitting, StatePrepareCommit:
	default:
		return nil, fmt.Errorf("transaction %s is not prepared for commit", id)
	}
	committed := snapshot(tx)
	committed.State = StateCommitted
	committed.Revision++
	committed.UpdatedAt = time.Now()
	return committed, nil
}
func (m *Manager) BuildAbortedSnapshot(id, producer string, epoch int64) (*Snapshot, error) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	if err := validateOwner(tx, producer, epoch); err != nil {
		return nil, err
	}
	switch tx.State {
	case StateCommitted:
		return nil, fmt.Errorf("transaction %s is already committed", id)
	case StateAborted:
		return snapshot(tx), nil
	case StateCommitting, StatePrepareCommit:
		return nil, fmt.Errorf("transaction %s cannot be aborted from state %s", id, tx.State)
	case StateOpen, StatePrepareAbort:
		aborted := snapshot(tx)
		aborted.State = StateAborted
		aborted.Revision++
		aborted.UpdatedAt = time.Now()
		return aborted, nil
	default:
		return nil, fmt.Errorf("transaction %s cannot be aborted from state %s", id, tx.State)
	}
}

func (m *Manager) TransactionsByState(states ...State) []*Transaction {
	wanted := make(map[State]struct{}, len(states))
	for _, state := range states {
		wanted[state] = struct{}{}
	}

	out := make([]*Transaction, 0)
	for i := range m.shards {
		s := &m.shards[i]
		s.mu.Lock()
		for _, tx := range s.txns {
			if tx.Expired {
				continue
			}
			if _, ok := wanted[tx.State]; ok {
				out = append(out, clone(tx))
			}
		}
		s.mu.Unlock()
	}
	return out
}
func (m *Manager) ExportState() map[string]*Snapshot {
	m.lockAllShards()
	defer m.unlockAllShards()
	return m.exportStateLocked()
}

func (m *Manager) lockAllShards() {
	for i := range m.shards {
		m.shards[i].mu.Lock()
	}
}

func (m *Manager) unlockAllShards() {
	for i := len(m.shards) - 1; i >= 0; i-- {
		m.shards[i].mu.Unlock()
	}
}

func (m *Manager) exportStateLocked() map[string]*Snapshot {
	out := make(map[string]*Snapshot)
	for i := range m.shards {
		for id, tx := range m.shards[i].txns {
			out[id] = snapshot(tx)
		}
	}
	return out
}

func (m *Manager) ImportState(state map[string]*Snapshot) error {
	if err := ValidateImportState(state); err != nil {
		return err
	}
	if len(state) > m.limits.MaxTransactions {
		return fmt.Errorf("transaction capacity exceeded: transactions=%d max_transactions=%d", len(state), m.limits.MaxTransactions)
	}
	for id, snap := range state {
		if err := m.validateSnapshotLimits(snap); err != nil {
			return fmt.Errorf("transaction snapshot %q: %w", id, err)
		}
	}
	m.lockAllShards()
	defer m.unlockAllShards()
	m.replaceStateLocked(state)
	return nil
}

func (m *Manager) replaceStateLocked(state map[string]*Snapshot) {
	if !m.decisionStateMatchesLocked(state) {
		m.advanceDecisionGenerationLocked()
	}
	for i := range m.shards {
		m.shards[i].txns = make(map[string]*Transaction)
		m.shards[i].prepared = make(map[string]struct{})
		m.shards[i].nonTerminal = make(map[string]struct{})
		m.shards[i].deadlines = nil
		m.shards[i].deadlineByID = make(map[string]*deadlineItem)
		m.shards[i].expirations = nil
		m.shards[i].expiryByID = make(map[string]*deadlineItem)
	}
	committed := make(map[committedOffsetKey]uint64)
	m.reservationMu.Lock()
	m.streamReservations = make(map[streamReservationKey]string)
	m.reservationMu.Unlock()
	for id, snap := range state {
		if snap == nil {
			continue
		}
		tx := transactionFromSnapshot(snap)
		m.observeProducerEpoch(snap.Epoch)
		m.shards[CoordinatorShardForCount(id, len(m.shards))].put(tx)
		m.reserveStreamsLocked(tx)
		if tx.State == StateCommitted {
			for _, op := range tx.Offsets {
				key := committedOffsetKey{group: op.Group, topic: op.Topic, partition: op.Partition, registrationEpoch: op.RegistrationEpoch}
				if current, ok := committed[key]; !ok || op.Offset > current {
					committed[key] = op.Offset
				}
			}
		}
	}
	m.committedOffsetMu.Lock()
	m.committedOffsets = committed
	m.committedOffsetMu.Unlock()
	m.transactionCount.Store(int64(len(state)))
}

func (m *Manager) ApplySnapshot(snap *Snapshot) {
	if snap == nil || snap.ID == "" {
		return
	}
	s := m.shardForID(snap.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, snap.ID, transactionDecisionTuple(s.txns[snap.ID]))
	if current := s.txns[snap.ID]; current != nil {
		m.releaseStreamReservationsLocked(current)
	} else {
		m.transactionCount.Add(1)
	}
	tx := transactionFromSnapshot(snap)
	m.observeProducerEpoch(snap.Epoch)
	s.put(tx)
	m.reserveStreamsLocked(tx)
	if snap.State == StateCommitted {
		m.indexCommittedOffsets(snap.Offsets)
	}
}

func (m *Manager) ApplyReplicatedSnapshot(snap *Snapshot) error {
	if err := validateSnapshot(snap); err != nil {
		return err
	}
	if err := m.validateSnapshotLimits(snap); err != nil {
		return err
	}
	s := m.shardForID(snap.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, snap.ID, transactionDecisionTuple(s.txns[snap.ID]))

	current, ok := s.txns[snap.ID]
	if !ok || snapshotIsNewer(current, snap) {
		if !ok {
			if err := m.reserveTransactionSlot(); err != nil {
				return err
			}
		}
		if current != nil {
			m.releaseStreamReservationsLocked(current)
		}
		s.replicatedGeneration++
		tx := transactionFromSnapshot(snap)
		m.observeProducerEpoch(snap.Epoch)
		s.put(tx)
		m.reserveStreamsLocked(tx)
		if snap.State == StateCommitted {
			m.indexCommittedOffsets(snap.Offsets)
		}
		return nil
	}
	if snapshotsEqual(current, snap) {
		s.replicatedGeneration++
		return nil
	}
	// A retried coordinator must re-propose its durable committing snapshot
	// before applying records. If this replica has already applied the exact
	// successor committed decision, the predecessor is an idempotent no-op;
	// it must never regress the terminal state.
	if committedSnapshotSucceeds(current, snap) {
		s.replicatedGeneration++
		return nil
	}
	return fmt.Errorf("stale transaction snapshot transactional_id=%s current_epoch=%d current_revision=%d incoming_epoch=%d incoming_revision=%d", snap.ID, current.Epoch, current.Revision, snap.Epoch, snap.Revision)
}

func (m *Manager) indexCommittedOffsets(offsets []OffsetOperation) {
	m.committedOffsetMu.Lock()
	defer m.committedOffsetMu.Unlock()
	for _, op := range offsets {
		key := committedOffsetKey{group: op.Group, topic: op.Topic, partition: op.Partition, registrationEpoch: op.RegistrationEpoch}
		if current, ok := m.committedOffsets[key]; !ok || op.Offset > current {
			m.committedOffsets[key] = op.Offset
		}
	}
}

// CommittedOffset is an O(1) decision-gated view used by the consumer group
// coordinator. Prepared and aborted transactions are never indexed.
func (m *Manager) CommittedOffset(group, topic string, partition int, registrationEpoch uint64) (uint64, bool) {
	m.committedOffsetMu.RLock()
	defer m.committedOffsetMu.RUnlock()
	offset, ok := m.committedOffsets[committedOffsetKey{group: group, topic: topic, partition: partition, registrationEpoch: registrationEpoch}]
	return offset, ok
}

func committedSnapshotSucceeds(current *Transaction, incoming *Snapshot) bool {
	return current != nil && incoming != nil &&
		current.ID == incoming.ID &&
		current.Mode == normalizeMode(incoming.Mode) &&
		current.Producer == incoming.Producer &&
		current.Epoch == incoming.Epoch &&
		current.CoordinatorEpoch == incoming.CoordinatorEpoch &&
		current.State == StateCommitted &&
		(incoming.State == StateCommitting || incoming.State == StatePrepareCommit) &&
		current.Revision == incoming.Revision+1 &&
		current.Ready == incoming.Ready &&
		current.Expired == incoming.Expired &&
		current.OffsetsMaterialized == incoming.OffsetsMaterialized &&
		current.OffsetReservationsPending == incoming.OffsetReservationsPending &&
		current.CreatedAt.Equal(incoming.CreatedAt) &&
		reflect.DeepEqual(current.Messages, incoming.Messages) &&
		reflect.DeepEqual(current.Streams, incoming.Streams) &&
		reflect.DeepEqual(current.Offsets, incoming.Offsets) &&
		reflect.DeepEqual(current.Participants, incoming.Participants) &&
		current.Deadline.Equal(incoming.Deadline)
}

func snapshotIsNewer(current *Transaction, incoming *Snapshot) bool {
	if incoming.Epoch != current.Epoch {
		return incoming.Epoch > current.Epoch
	}
	if incoming.Revision != current.Revision {
		return incoming.Revision > current.Revision
	}
	return false
}

// ValidateImportState rejects incomplete transaction state before a journal
// or Raft snapshot can mutate the live manager.
func ValidateImportState(state map[string]*Snapshot) error {
	for id, snap := range state {
		if snap == nil {
			return fmt.Errorf("transaction snapshot %q is nil", id)
		}
		if snap.ID != id {
			return fmt.Errorf("transaction snapshot key %q does not match id %q", id, snap.ID)
		}
		if err := validateSnapshot(snap); err != nil {
			return fmt.Errorf("transaction snapshot %q: %w", id, err)
		}
	}
	return nil
}

func validateSnapshot(snap *Snapshot) error {
	if snap == nil || snap.ID == "" || snap.Producer == "" {
		return fmt.Errorf("invalid transaction snapshot identity")
	}
	if snap.Epoch < 0 {
		return fmt.Errorf("transaction snapshot has negative epoch %d", snap.Epoch)
	}
	if snap.Revision == 0 {
		return fmt.Errorf("transaction snapshot is missing revision; clean bootstrap required")
	}
	if snap.OffsetReservationsPending && (snap.Mode != ModeProcessingV1 || len(snap.Offsets) == 0 || snap.Expired || snap.Ready || snap.OffsetsMaterialized) {
		return fmt.Errorf("invalid pending offset reservation snapshot")
	}
	switch snap.State {
	case StateOpen, StateCommitting, StatePrepareCommit, StatePrepareAbort, StateCommitted, StateAborted:
	default:
		return fmt.Errorf("transaction snapshot has invalid state %q", snap.State)
	}
	if snap.CreatedAt.IsZero() || snap.UpdatedAt.IsZero() || snap.UpdatedAt.Before(snap.CreatedAt) {
		return fmt.Errorf("transaction snapshot has invalid timestamps")
	}
	return nil
}

func snapshotsEqual(current *Transaction, incoming *Snapshot) bool {
	return current.ID == incoming.ID &&
		current.Mode == normalizeMode(incoming.Mode) &&
		current.Producer == incoming.Producer &&
		current.Epoch == incoming.Epoch &&
		current.CoordinatorEpoch == incoming.CoordinatorEpoch &&
		current.Revision == incoming.Revision &&
		current.Ready == incoming.Ready &&
		current.Expired == incoming.Expired &&
		current.OffsetsMaterialized == incoming.OffsetsMaterialized &&
		current.OffsetReservationsPending == incoming.OffsetReservationsPending &&
		current.State == incoming.State &&
		current.CreatedAt.Equal(incoming.CreatedAt) &&
		current.UpdatedAt.Equal(incoming.UpdatedAt) &&
		reflect.DeepEqual(current.Messages, incoming.Messages) &&
		reflect.DeepEqual(current.Streams, incoming.Streams) &&
		reflect.DeepEqual(current.Offsets, incoming.Offsets) &&
		reflect.DeepEqual(current.Participants, incoming.Participants) &&
		maps.Equal(current.SequenceByPartition, incoming.SequenceByPartition) &&
		maps.Equal(current.RequestAssignments, incoming.RequestAssignments) &&
		current.Deadline.Equal(incoming.Deadline)
}

// ReplicatedApplyGeneration returns the shard-local Raft application fence.
func (m *Manager) ReplicatedApplyGeneration(id string) uint64 {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replicatedGeneration
}

// RestoreSnapshotIfCurrent atomically rolls back one speculative local
// mutation. The snapshot and Raft generation guards prevent a late failure
// from overwriting a replicated application or a concurrent recovery step.
func (m *Manager) RestoreSnapshotIfCurrent(expected, previous *Snapshot, replicatedGeneration uint64) bool {
	if expected == nil || expected.ID == "" || previous != nil && previous.ID != expected.ID {
		return false
	}
	s := m.shardForID(expected.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, expected.ID, transactionDecisionTuple(s.txns[expected.ID]))
	if s.replicatedGeneration != replicatedGeneration {
		return false
	}

	current := s.txns[expected.ID]
	if current == nil || !snapshotsEqual(current, expected) {
		return false
	}
	m.releaseStreamReservationsLocked(current)
	if previous == nil {
		s.remove(expected.ID)
		m.releaseTransactionSlot()
		return true
	}

	tx := transactionFromSnapshot(previous)
	m.observeProducerEpoch(previous.Epoch)
	s.put(tx)
	m.reserveStreamsLocked(tx)
	if previous.State == StateCommitted {
		m.indexCommittedOffsets(previous.Offsets)
	}
	return true
}

func (m *Manager) Delete(id string) {
	s := m.shardForID(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	defer m.recordDecisionChangeLocked(s, id, transactionDecisionTuple(s.txns[id]))
	if tx := s.txns[id]; tx != nil {
		m.releaseStreamReservationsLocked(tx)
		m.releaseTransactionSlot()
	}
	s.remove(id)
}

func activeLocked(s *managerShard, id string) (*Transaction, error) {
	tx, ok := s.txns[id]
	if !ok {
		return nil, fmt.Errorf("transaction %s not found", id)
	}
	if tx.State != StateOpen {
		return nil, fmt.Errorf("transaction %s is %s", id, tx.State)
	}
	if tx.OffsetReservationsPending {
		return nil, fmt.Errorf("transaction %s is frozen for offset reservation", id)
	}
	return tx, nil
}

func validateOwner(tx *Transaction, producer string, epoch int64) error {
	if tx.Expired {
		return fmt.Errorf("transaction %s is expired; call INIT_PRODUCER_ID first", tx.ID)
	}
	if producer == "" {
		return fmt.Errorf("missing transactional producer")
	}
	if tx.Producer != producer {
		return fmt.Errorf("transaction owner mismatch transactional_id=%s producer=%s requested=%s", tx.ID, tx.Producer, producer)
	}
	if epoch != tx.Epoch {
		return fmt.Errorf("producer fenced transactional_id=%s current_epoch=%d requested_epoch=%d", tx.ID, tx.Epoch, epoch)
	}
	return nil
}

func clone(tx *Transaction) *Transaction {
	if tx == nil {
		return nil
	}
	out := *tx
	out.Messages = append([]MessageOperation(nil), tx.Messages...)
	out.Streams = append([]StreamOperation(nil), tx.Streams...)
	out.Offsets = cloneOffsetOperations(tx.Offsets)
	out.Participants = append([]Participant(nil), tx.Participants...)
	return &out
}

func snapshot(tx *Transaction) *Snapshot {
	if tx == nil {
		return nil
	}
	return &Snapshot{
		ID:                        tx.ID,
		Mode:                      tx.Mode,
		Producer:                  tx.Producer,
		Epoch:                     tx.Epoch,
		CoordinatorEpoch:          tx.CoordinatorEpoch,
		Revision:                  tx.Revision,
		Ready:                     tx.Ready,
		Expired:                   tx.Expired,
		OffsetsMaterialized:       tx.OffsetsMaterialized,
		OffsetReservationsPending: tx.OffsetReservationsPending,
		State:                     tx.State,
		Messages:                  append([]MessageOperation(nil), tx.Messages...),
		Streams:                   append([]StreamOperation(nil), tx.Streams...),
		Offsets:                   cloneOffsetOperations(tx.Offsets),
		Participants:              append([]Participant(nil), tx.Participants...),
		SequenceByPartition:       maps.Clone(tx.SequenceByPartition),
		RequestAssignments:        maps.Clone(tx.RequestAssignments),
		Deadline:                  tx.Deadline,
		CreatedAt:                 tx.CreatedAt,
		UpdatedAt:                 tx.UpdatedAt,
	}
}

func transactionFromSnapshot(snap *Snapshot) *Transaction {
	return &Transaction{
		ID:                        snap.ID,
		Mode:                      normalizeMode(snap.Mode),
		Producer:                  snap.Producer,
		Epoch:                     snap.Epoch,
		CoordinatorEpoch:          snap.CoordinatorEpoch,
		Revision:                  snap.Revision,
		Ready:                     snap.Ready,
		Expired:                   snap.Expired,
		OffsetsMaterialized:       snap.OffsetsMaterialized,
		OffsetReservationsPending: snap.OffsetReservationsPending,
		State:                     snap.State,
		Messages:                  append([]MessageOperation(nil), snap.Messages...),
		Streams:                   append([]StreamOperation(nil), snap.Streams...),
		Offsets:                   cloneOffsetOperations(snap.Offsets),
		Participants:              append([]Participant(nil), snap.Participants...),
		SequenceByPartition:       maps.Clone(snap.SequenceByPartition),
		RequestAssignments:        maps.Clone(snap.RequestAssignments),
		Deadline:                  snap.Deadline,
		CreatedAt:                 snap.CreatedAt,
		UpdatedAt:                 snap.UpdatedAt,
	}
}

func normalizeMode(mode Mode) Mode {
	if mode == "" {
		return ModeLegacy
	}
	return mode
}

func newProducerID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", fmt.Errorf("generate producer id: %w", err)
	}
	return "txn-" + hex.EncodeToString(id[:]), nil
}

func cloneOffsetOperations(offsets []OffsetOperation) []OffsetOperation {
	result := append([]OffsetOperation(nil), offsets...)
	for i := range result {
		if result[i].Ownership != nil {
			token := *result[i].Ownership
			result[i].Ownership = &token
		}
	}
	return result
}
