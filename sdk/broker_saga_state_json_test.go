package sdk

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBrokerSagaStateInteroperability(t *testing.T) {
	data, err := os.ReadFile("../contracts/fixtures/saga-state-compatibility.json")
	require.NoError(t, err)
	var fixtures map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &fixtures))
	for _, name := range []string{"legacy_go", "shared"} {
		t.Run(name, func(t *testing.T) {
			var record BrokerSagaStateRecord
			require.NoError(t, json.Unmarshal(fixtures[name], &record))
			require.Equal(t, "order-17", record.State.ID)
			require.Equal(t, "stable-stock-command", record.State.Effects["stock"].CommandID)
			require.Equal(t, EffectEnqueued, record.State.Effects["stock"].Status)
			require.Equal(t, []string{"created"}, record.ProcessedEventIDs)
			record.SchemaVersion = brokerSagaStateVersion
			output, err := json.Marshal(record)
			require.NoError(t, err)
			var written struct {
				State map[string]json.RawMessage `json:"state"`
			}
			require.NoError(t, json.Unmarshal(output, &written))
			require.JSONEq(t, `{"count":2}`, string(written.State["data"]))
			require.Contains(t, string(written.State["effects"]), `"status":"PENDING"`)
			require.NotContains(t, written.State, "ID")
		})
	}
}

func TestBrokerSagaStatePreservesEmptyAndOpaqueGoData(t *testing.T) {
	for _, data := range []string{"", " ", "opaque", "{}"} {
		written, err := json.Marshal(SagaState{Data: data})
		require.NoError(t, err)
		var state SagaState
		require.NoError(t, json.Unmarshal(written, &state))
		require.Equal(t, data, state.Data)
	}
}
