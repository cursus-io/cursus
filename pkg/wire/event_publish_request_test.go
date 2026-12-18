package wire

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEventPublishCommandPreservesFieldBoundaries(t *testing.T) {
	const metadata = "{\"source\": \"contains message=other and topic=wrong\"}"
	const body = "the original payload"
	for _, command := range []Command{CommandPublish, CommandTxnPublish} {
		t.Run(command.String(), func(t *testing.T) {
			raw, err := RenderCommand(command, CommandPayload{
				Fields:     map[string]string{"message": body, "event_id": "stable-id", "event_type": "message=event-kind", "metadata": metadata},
				FieldOrder: []string{"message", "metadata", "event_type", "event_id"},
			})
			require.NoError(t, err)
			got, payload, err := ParseCommandText(raw)
			require.NoError(t, err)
			require.Equal(t, command, got)
			require.Equal(t, body, payload.Fields["message"])
			require.Equal(t, "stable-id", payload.Fields["event_id"])
			require.Equal(t, "message=event-kind", payload.Fields["event_type"])
			decoded, err := base64.RawURLEncoding.DecodeString(payload.Fields["metadata_b64"])
			require.NoError(t, err)
			require.Equal(t, metadata, string(decoded))
		})
	}

	_, raw, err := ParseCommandText("TXN_PUBLISH event_id=stable-id event_type=message=literal metadata=k=v message=original")
	require.NoError(t, err)
	require.Equal(t, "message=literal", raw.Fields["event_type"])
	require.Equal(t, "k=v", raw.Fields["metadata"])
	require.Equal(t, "original", raw.Fields["message"])
}

func TestPublishAcknowledgementSuppressionWithEventID(t *testing.T) {
	for _, tc := range []struct {
		command  string
		suppress bool
	}{
		{"PUBLISH acks=0 event_id=stable-id message=payload", false},
		{"PUBLISH acks=0 event_id= message=payload", false},
		{"PUBLISH acks=0 message=literal event_id=body-only", true},
	} {
		_, _, suppressed, err := requestFramePayload([]byte(tc.command))
		require.NoError(t, err)
		require.Equal(t, tc.suppress, suppressed)
	}
}
