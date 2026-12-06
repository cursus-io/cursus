package sdk

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSagaDeadlineSurvivesStateReplayAndPreservesCompensationID(t *testing.T) {
	now := time.Unix(3600, 0).UTC()
	command := Command{ID: "refund-once", EffectID: "refund", Type: "Refund"}
	state := SagaState{Status: SagaRunning, Effects: map[string]EffectState{"refund": {CommandID: command.ID}}}
	require.NoError(t, state.ScheduleCompensationRetry("refund-retry", now, command))
	data, err := json.Marshal(state)
	require.NoError(t, err)
	var restored SagaState
	require.NoError(t, json.Unmarshal(data, &restored))
	require.Equal(t, SagaCompensating, restored.Status)

	runtime := &BrokerSagaRuntime{config: BrokerSagaRuntimeConfig{
		SagaType: "orders", ServiceName: "worker", EnvironmentID: "test",
	}, now: func() time.Time { return now }}
	input := BrokerSagaInput{SagaID: "order-1", RunID: "run-1", Event: EventEnvelope{
		EventID:   runtime.deadlineEventID(runtime.StreamKey("order-1", "run-1"), "refund-retry", now),
		EventType: SagaDeadlineElapsed,
		Payload:   json.RawMessage(`{"deadline_id":"refund-retry"}`),
	}}
	transition := cloneBrokerSagaState(restored)
	deadline, found, err := runtime.takeDeadline(input, &transition)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, command.ID, runtime.prepareCommand(*deadline.Compensation, &transition, input.Event.EventID, 0).ID)
	require.Contains(t, restored.Deadlines, "refund-retry", "uncommitted handling cannot cancel the durable deadline")
	_, found, err = runtime.takeDeadline(input, &transition)
	require.NoError(t, err)
	require.False(t, found, "redelivery after the committed transition cannot enqueue compensation again")

	require.NoError(t, restored.ScheduleDeadline("refund-retry", now.Add(time.Minute)))
	_, found, err = runtime.takeDeadline(input, &restored)
	require.NoError(t, err)
	require.False(t, found, "a rescheduled deadline has a different occurrence identity")
}
