package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// SagaDeadlineElapsed is an inbox event emitted by a Saga deadline worker.
const SagaDeadlineElapsed = "saga.deadline.elapsed"

type SagaDeadline struct {
	DueAt        time.Time `json:"due_at"`
	Compensation *Command  `json:"compensation,omitempty"`
}

// ScheduleDeadline records a deadline in the next committed Saga transition.
// Use distinct IDs for distinct occurrences of a recurring deadline.
func (s *SagaState) ScheduleDeadline(id string, dueAt time.Time) error {
	return s.scheduleDeadline(id, dueAt, nil)
}

// ScheduleCompensationRetry records a retry of an already identified command.
// The original command ID must identify the same external operation on retries.
func (s *SagaState) ScheduleCompensationRetry(id string, dueAt time.Time, command Command) error {
	if command.Type == "" || command.EffectID == "" || command.ID == "" {
		return fmt.Errorf("compensation retry requires a command type, effect ID and original command ID")
	}
	if original := s.Effects[command.EffectID].CommandID; original != "" && original != command.ID {
		return fmt.Errorf("compensation retry changed the command ID for effect %q", command.EffectID)
	}
	if err := s.scheduleDeadline(id, dueAt, &command); err != nil {
		return err
	}
	s.Status = SagaCompensating
	return nil
}

func (s *SagaState) scheduleDeadline(id string, dueAt time.Time, compensation *Command) error {
	if id == "" || dueAt.IsZero() {
		return fmt.Errorf("deadline ID and due time are required")
	}
	if s.Deadlines == nil {
		s.Deadlines = make(map[string]SagaDeadline)
	}
	s.Deadlines[id] = SagaDeadline{DueAt: dueAt.UTC(), Compensation: compensation}
	return nil
}

// CancelDeadline cancels an occurrence when the enclosing transition commits.
func (s *SagaState) CancelDeadline(id string) {
	delete(s.Deadlines, id)
}

type sagaDeadlineSignal struct {
	ID string `json:"deadline_id"`
}

// SagaDeadlinePublisher publishes a due event to the original Saga inbox, routing
// it with the same run key used for the Saga's other inputs.
type SagaDeadlinePublisher func(context.Context, string, EventEnvelope) error

// DispatchDueDeadlines reloads a known run from committed state and emits its
// due inbox events. Delivery may be repeated across workers and restarts. Handle
// consumes an occurrence and advances its inbox offset in one transaction.
func (r *BrokerSagaRuntime) DispatchDueDeadlines(ctx context.Context, sagaID, runID string, publish SagaDeadlinePublisher) (int, error) {
	if publish == nil {
		return 0, fmt.Errorf("deadline inbox publisher is required")
	}
	record, _, err := r.load(sagaID, runID)
	if err != nil {
		return 0, err
	}
	if record.State.Status == SagaCompleted || record.State.Status == SagaFailed {
		return 0, nil
	}
	now := r.now()
	ids := make([]string, 0, len(record.State.Deadlines))
	for id, deadline := range record.State.Deadlines {
		if !deadline.DueAt.After(now) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		first, second := record.State.Deadlines[ids[i]], record.State.Deadlines[ids[j]]
		if first.DueAt.Equal(second.DueAt) {
			return ids[i] < ids[j]
		}
		return first.DueAt.Before(second.DueAt)
	})
	key := r.StreamKey(sagaID, runID)
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return i, err
		}
		deadline := record.State.Deadlines[id]
		payload, err := json.Marshal(sagaDeadlineSignal{ID: id})
		if err != nil {
			return i, err
		}
		event := EventEnvelope{
			EventID: r.deadlineEventID(key, id, deadline.DueAt), EventType: SagaDeadlineElapsed,
			SchemaVersion: 1, AggregateType: r.config.SagaType, AggregateID: sagaID,
			OccurredAt: deadline.DueAt, CorrelationID: record.State.CorrelationID, Payload: payload,
		}
		if err := publish(ctx, key, event); err != nil {
			return i, fmt.Errorf("publish Saga deadline %q: %w", id, err)
		}
	}
	return len(ids), nil
}

func (r *BrokerSagaRuntime) deadlineEventID(key, id string, dueAt time.Time) string {
	return brokerSagaUUID("deadline", r.config.EnvironmentID, r.config.ServiceName, key, id, dueAt.UTC().Format(time.RFC3339Nano)).String()
}

// takeDeadline checks the committed occurrence before an inbox event can start
// domain work. Old deliveries after cancellation or rescheduling are harmless.
func (r *BrokerSagaRuntime) takeDeadline(input BrokerSagaInput, state *SagaState) (SagaDeadline, bool, error) {
	var signal sagaDeadlineSignal
	if err := json.Unmarshal(input.Event.Payload, &signal); err != nil || signal.ID == "" {
		return SagaDeadline{}, false, fmt.Errorf("invalid Saga deadline event")
	}
	deadline, ok := state.Deadlines[signal.ID]
	if !ok || state.Status == SagaCompleted || state.Status == SagaFailed ||
		r.deadlineEventID(r.StreamKey(input.SagaID, input.RunID), signal.ID, deadline.DueAt) != input.Event.EventID {
		return SagaDeadline{}, false, nil
	}
	if deadline.DueAt.After(r.now()) {
		return SagaDeadline{}, false, fmt.Errorf("saga deadline %q is not due", signal.ID)
	}
	state.CancelDeadline(signal.ID)
	return deadline, true, nil
}
