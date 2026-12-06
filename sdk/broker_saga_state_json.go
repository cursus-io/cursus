package sdk

import (
	"bytes"
	"encoding/json"
)

const brokerSagaStateVersion = 2

type sagaStateFields SagaState

type sagaStateJSON struct {
	sagaStateFields
	Data json.RawMessage `json:"data,omitempty"`
}

func (s SagaState) MarshalJSON() ([]byte, error) {
	var data json.RawMessage
	trimmed := bytes.TrimSpace([]byte(s.Data))
	if s.Data != "" {
		if len(trimmed) != 0 && trimmed[0] == '{' && json.Valid(trimmed) {
			data = trimmed
		} else {
			// Retain data used by Go applications that store opaque strings.
			encoded, err := json.Marshal(s.Data)
			if err != nil {
				return nil, err
			}
			data = encoded
		}
	}
	fields := sagaStateFields(s)
	fields.Effects = make(map[string]EffectState, len(s.Effects))
	for id, effect := range s.Effects {
		if effect.Status == EffectEnqueued {
			effect.Status = "PENDING"
		}
		fields.Effects[id] = effect
	}
	return json.Marshal(sagaStateJSON{sagaStateFields: fields, Data: data})
}

func (s *SagaState) UnmarshalJSON(data []byte) error {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(data, &object); err != nil {
		return err
	}
	if _, legacy := object["ID"]; legacy {
		remapLegacySagaKeys(object, map[string]string{
			"ID": "saga_id", "Type": "saga_type", "AssociationKey": "association_key",
			"CorrelationID": "correlation_id", "Status": "status", "Step": "step_id",
			"Data": "data", "RetryCount": "retry_count", "LastError": "last_error",
			"RunID": "run_id", "NextSequence": "next_sequence", "Outcome": "outcome",
			"UpdatedAt": "updated_at", "Version": "version", "Effects": "effects", "Deadlines": "deadlines",
		})
		if raw := object["effects"]; len(raw) != 0 {
			var effects map[string]map[string]json.RawMessage
			if err := json.Unmarshal(raw, &effects); err != nil {
				return err
			}
			for _, effect := range effects {
				remapLegacySagaKeys(effect, map[string]string{
					"ID": "effect_id", "Step": "step_id", "Status": "status", "CommandID": "command_id",
					"Published": "published", "Attempts": "attempts", "LastError": "last_error", "UpdatedAt": "updated_at",
				})
			}
			encoded, err := json.Marshal(effects)
			if err != nil {
				return err
			}
			object["effects"] = encoded
		}
		encoded, err := json.Marshal(object)
		if err != nil {
			return err
		}
		data = encoded
	}
	var wire sagaStateJSON
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	state := SagaState(wire.sagaStateFields)
	if len(wire.Data) != 0 && wire.Data[0] == '"' {
		if err := json.Unmarshal(wire.Data, &state.Data); err != nil {
			return err
		}
	} else if !bytes.Equal(wire.Data, []byte("null")) {
		state.Data = string(wire.Data)
	}
	for id, effect := range state.Effects {
		if effect.Status == "PENDING" {
			effect.Status = EffectEnqueued
			state.Effects[id] = effect
		}
	}
	*s = state
	return nil
}

func remapLegacySagaKeys(value map[string]json.RawMessage, names map[string]string) {
	for previous, current := range names {
		if raw, ok := value[previous]; ok {
			value[current] = raw
			delete(value, previous)
		}
	}
}
