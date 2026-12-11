package controller

import (
	"context"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
)

func decodePublishEventMetadata(args map[string]string) string {
	if encoded, ok := args["metadata_b64"]; ok {
		if _, duplicate := args["metadata"]; duplicate {
			return "ERROR: invalid_event_metadata"
		}
		data, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil {
			return "ERROR: invalid_event_metadata"
		}
		args["metadata"] = string(data)
	}
	return ""
}

func resolvePublishEvent(ctx context.Context, p *topic.Partition, incoming *types.Message, checkOnly bool) (*types.Message, string) {
	previous, committed, err := p.FindPublishEvent(ctx, incoming.EventID)
	if err != nil {
		return nil, fmt.Sprintf("ERROR: event_id_lookup_failed reason=%q", err.Error())
	}
	if previous == nil {
		if checkOnly {
			return nil, "OK found=false"
		}
		return nil, ""
	}
	if previous.Key != incoming.Key || previous.Payload != incoming.Payload ||
		previous.EventType != incoming.EventType || previous.SchemaVersion != incoming.SchemaVersion ||
		previous.AggregateVersion != incoming.AggregateVersion || previous.Metadata != incoming.Metadata {
		return nil, fmt.Sprintf("ERROR: event_id_conflict offset=%d", previous.Offset)
	}
	if committed {
		if checkOnly {
			return nil, fmt.Sprintf("OK found=true offset=%d", previous.Offset)
		}
		if incoming.TransactionalID != "" {
			// A different writer won after the coordinator's lookup. Reject
			// this attempt instead of silently skipping its reserved sequence.
			return nil, fmt.Sprintf("ERROR: event_id_already_committed offset=%d", previous.Offset)
		}
		return previous, ""
	}
	if incoming.TransactionalID != "" && previous.TransactionalID == incoming.TransactionalID &&
		previous.ProducerID == incoming.ProducerID && previous.Epoch == incoming.Epoch && previous.SeqNum == incoming.SeqNum {
		// Keep the normal producer-sequence retry path for this write.
		return nil, ""
	}
	return nil, "ERROR: event_id_pending retryable=true"
}

func (ch *CommandHandler) checkTransactionPublishEvent(ctx context.Context, name string, partition int, msg types.Message) (*uint64, string) {
	command := fmt.Sprintf("PUBLISH_EVENT topic=%s partition=%d producerId=%s acks=all event_id=%s event_check=true",
		name, partition, msg.ProducerID, msg.EventID)
	command = publishTransactionMessageBody(command, msg)
	internal := NewInternalClientContext("default-group", 0)
	internal.SetRequestContext(ctx)
	reply := ch.handlePublish(command, internal)
	if strings.HasPrefix(reply, "ERROR:") {
		return nil, reply
	}
	if reply == "OK found=false" {
		return nil, ""
	}
	if offset, found := strings.CutPrefix(reply, "OK found=true offset="); found {
		if value, err := strconv.ParseUint(offset, 10, 64); err == nil {
			return &value, ""
		}
	}
	return nil, "ERROR: event_id_lookup_failed reason=unexpected_lookup_response"
}
