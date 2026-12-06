package sdk

import (
	"fmt"
	"time"
)

const (
	SagaRunning      = "RUNNING"
	SagaWaiting      = "WAITING"
	SagaCompleted    = "COMPLETED"
	SagaCompensating = "COMPENSATING"
	SagaFailed       = "FAILED"
)

// SagaState is the broker-native state payload reconstructed from the Saga
// state topic. It deliberately has no database adapter or local outbox API.
type SagaState struct {
	ID             string                  `json:"saga_id"`
	Type           string                  `json:"saga_type"`
	AssociationKey string                  `json:"association_key"`
	CorrelationID  string                  `json:"correlation_id"`
	Status         string                  `json:"status"`
	Step           string                  `json:"step_id"`
	Data           string                  `json:"-"`
	RetryCount     int                     `json:"retry_count"`
	LastError      string                  `json:"last_error"`
	RunID          string                  `json:"run_id"`
	NextSequence   uint64                  `json:"next_sequence"`
	Outcome        string                  `json:"outcome"`
	UpdatedAt      time.Time               `json:"updated_at"`
	Version        uint64                  `json:"version,omitempty"`
	Effects        map[string]EffectState  `json:"effects"`
	Deadlines      map[string]SagaDeadline `json:"deadlines,omitempty"`
	Compensation   *SagaCompensationState  `json:"compensation,omitempty"`
}

const (
	EffectEnqueued  = "ENQUEUED"
	EffectSucceeded = "SUCCEEDED"
	EffectFailed    = "FAILED"
)

type EffectState struct {
	ID        string    `json:"effect_id"`
	Step      string    `json:"step_id"`
	Status    string    `json:"status"`
	CommandID string    `json:"command_id"`
	Published bool      `json:"published"`
	Attempts  int       `json:"attempts"`
	LastError string    `json:"last_error"`
	UpdatedAt time.Time `json:"updated_at"`
}

// SagaCompensationState preserves the explicit compensation progress of a run.
type SagaCompensationState struct {
	Step      string    `json:"step_id"`
	Status    string    `json:"status"`
	Attempts  int       `json:"attempts"`
	LastError string    `json:"last_error"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Command is an application command emitted in the broker transaction with
// the corresponding Saga state and immutable execution history records.
type Command struct {
	ID            string
	EffectID      string
	Type          string
	SagaType      string
	SagaID        string
	CorrelationID string
	CausationID   string
	Payload       string
}

const SagaHistorySchemaV1 uint32 = 1

const (
	SagaHistoryRunStarted            = "run.started"
	SagaHistoryRunWaiting            = "run.waiting"
	SagaHistoryStepStarted           = "step.started"
	SagaHistoryStepCompleted         = "step.completed"
	SagaHistoryStepFailed            = "step.failed"
	SagaHistoryCommandEnqueued       = "command.enqueued"
	SagaHistoryCommandPublished      = "command.published"
	SagaHistoryCommandSucceeded      = "command.succeeded"
	SagaHistoryCommandFailed         = "command.failed"
	SagaHistoryCompensationStarted   = "compensation.started"
	SagaHistoryCompensationCompleted = "compensation.completed"
	SagaHistoryCompensationFailed    = "compensation.failed"
	SagaHistoryRunCompleted          = "run.completed"
	SagaHistoryRunFailed             = "run.failed"
	SagaHistoryRunCompensated        = "run.compensated"
)

const (
	SagaOutcomeSucceeded   = "SUCCEEDED"
	SagaOutcomeCompensated = "COMPENSATED"
	SagaOutcomeFailed      = "FAILED"
)

// SagaHistoryEvent is the language-independent append-only v1 contract.
// Sequence, source_offset, and aggregate_version are JSON strings.
type SagaHistoryEvent struct {
	HistorySchemaVersion uint32    `json:"history_schema_version"`
	HistoryEventID       string    `json:"history_event_id"`
	EnvironmentID        string    `json:"environment_id"`
	ServiceName          string    `json:"service_name"`
	SagaType             string    `json:"saga_type"`
	SagaID               string    `json:"saga_id"`
	RunID                string    `json:"run_id"`
	Sequence             uint64    `json:"sequence,string"`
	EventType            string    `json:"event_type"`
	OccurredAt           time.Time `json:"occurred_at"`
	RecordedAt           time.Time `json:"recorded_at"`
	StepID               string    `json:"step_id,omitempty"`
	Attempt              uint32    `json:"attempt,omitempty"`
	CommandID            string    `json:"command_id,omitempty"`
	EffectID             string    `json:"effect_id,omitempty"`
	SourceEventID        string    `json:"source_event_id,omitempty"`
	CorrelationID        string    `json:"correlation_id,omitempty"`
	CausationID          string    `json:"causation_id,omitempty"`
	SourceTopic          string    `json:"source_topic,omitempty"`
	SourcePartition      int       `json:"source_partition"`
	SourceOffset         uint64    `json:"source_offset,string"`
	AggregateType        string    `json:"aggregate_type,omitempty"`
	AggregateID          string    `json:"aggregate_id,omitempty"`
	AggregateVersion     uint64    `json:"aggregate_version,string,omitempty"`
	Payload              string    `json:"payload,omitempty"`
	Error                string    `json:"error,omitempty"`
}

type SagaHistoryOptions struct {
	EnvironmentID string
	ServiceName   string
}

func (o SagaHistoryOptions) validate() error {
	if o.EnvironmentID == "" || o.ServiceName == "" {
		return fmt.Errorf("saga history requires environment and service name")
	}
	return nil
}
