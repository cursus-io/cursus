package wire

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"
)

const (
	commandPayloadMagic   uint32 = 0x43525132 // CRQ2
	commandPayloadVersion uint16 = 2
	maxCommandArguments          = 1024
)

// CommandPayload is the deterministic request schema for commands that do not
// carry a native record batch. Command identity lives in the frame header.
type CommandPayload struct {
	Positionals []string
	Fields      map[string]string
	FieldOrder  []string
}

func ParseCommandText(text string) (Command, CommandPayload, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return CommandUnknown, CommandPayload{}, fmt.Errorf("command is empty")
	}
	commandName, rest, _ := strings.Cut(text, " ")
	command, err := ParseCommand(commandName)
	if err != nil {
		return CommandUnknown, CommandPayload{}, err
	}
	payload := CommandPayload{Fields: make(map[string]string)}
	addField := func(key, value string) error {
		if !validFieldName(key) {
			return fmt.Errorf("invalid command field %q", key)
		}
		if _, duplicate := payload.Fields[key]; duplicate {
			return fmt.Errorf("duplicate command field %q", key)
		}
		payload.Fields[key] = value
		payload.FieldOrder = append(payload.FieldOrder, key)
		return nil
	}

	rest, trailing := splitCommandTextArguments(rest)

	for _, part := range strings.Fields(rest) {
		key, value, field := strings.Cut(part, "=")
		if !field {
			payload.Positionals = append(payload.Positionals, part)
			continue
		}
		if err := addField(key, value); err != nil {
			return CommandUnknown, CommandPayload{}, err
		}
	}
	for _, field := range trailing {
		if err := addField(field[0], field[1]); err != nil {
			return CommandUnknown, CommandPayload{}, err
		}
	}
	return command, payload, nil
}

// HasPublishEventID reports whether command text contains an event_id header
// option. Text in the metadata or message body does not count as a header.
func HasPublishEventID(text string) bool {
	if !strings.Contains(text, "event_id=") {
		return false
	}
	header, _ := splitCommandTextArguments(text)
	for _, field := range strings.Fields(header) {
		if strings.HasPrefix(field, "event_id=") {
			return true
		}
	}
	return false
}

func splitCommandTextArguments(rest string) (string, [][2]string) {
	var trailing [][2]string
	if messageIndex := commandFieldIndex(rest, "message="); messageIndex >= 0 {
		message := strings.TrimSpace(rest[messageIndex+len("message="):])
		rest = strings.TrimSpace(rest[:messageIndex])
		if metadataIndex := commandFieldIndex(rest, "metadata="); metadataIndex >= 0 {
			metadata := strings.TrimSpace(rest[metadataIndex+len("metadata="):])
			rest = strings.TrimSpace(rest[:metadataIndex])
			trailing = append(trailing, [2]string{"metadata", metadata})
		}
		trailing = append(trailing, [2]string{"message", message})
	} else if payloadIndex := commandFieldIndex(rest, "payload="); payloadIndex >= 0 {
		value := strings.TrimSpace(rest[payloadIndex+len("payload="):])
		rest = strings.TrimSpace(rest[:payloadIndex])
		trailing = append(trailing, [2]string{"payload", value})
	}
	return rest, trailing
}

func commandFieldIndex(text, field string) int {
	for offset := 0; offset < len(text); {
		index := strings.Index(text[offset:], field)
		if index < 0 {
			break
		}
		index += offset
		if index == 0 || isCommandSpace(text[index-1]) {
			return index
		}
		offset = index + len(field)
	}
	return -1
}

// ValidPublishEventID reports whether an ID can be carried in a publish command.
func ValidPublishEventID(id string) bool {
	if len(id) == 0 || len(id) > 249 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9',
			c == '_', c == '-', c == '.', c == ':':
		default:
			return false
		}
	}
	return true
}

func isCommandSpace(value byte) bool {
	return value == ' ' || value == '\t' || value == '\r' || value == '\n'
}

func EncodeCommandPayload(payload CommandPayload) ([]byte, error) {
	if len(payload.Positionals) > maxCommandArguments || len(payload.Fields) > maxCommandArguments {
		return nil, fmt.Errorf("command argument count exceeds maximum %d", maxCommandArguments)
	}
	keys := append([]string(nil), payload.FieldOrder...)
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, duplicate := seen[key]; duplicate {
			return nil, fmt.Errorf("duplicate command field order entry %q", key)
		}
		if _, exists := payload.Fields[key]; !exists {
			return nil, fmt.Errorf("field order references missing field %q", key)
		}
		seen[key] = struct{}{}
	}
	for key := range payload.Fields {
		if !validFieldName(key) {
			return nil, fmt.Errorf("invalid command field %q", key)
		}
		if _, ordered := seen[key]; !ordered {
			keys = append(keys, key)
		}
	}
	if len(payload.FieldOrder) == 0 {
		sort.Strings(keys)
	}
	encoder := newBinaryEncoder(MaxFramePayload)
	encoder.uint32(commandPayloadMagic)
	encoder.uint16(commandPayloadVersion)
	// #nosec G115 -- argument counts are bounded by maxCommandArguments above.
	encoder.uint16(uint16(len(payload.Positionals)))
	for _, positional := range payload.Positionals {
		if positional == "" || strings.ContainsAny(positional, " \t\r\n") {
			return nil, fmt.Errorf("invalid positional command argument %q", positional)
		}
		encoder.string(positional)
	}
	// #nosec G115 -- field count is bounded by maxCommandArguments above.
	encoder.uint16(uint16(len(keys)))
	for _, key := range keys {
		encoder.string(key)
		encoder.string(payload.Fields[key])
	}
	return encoder.result()
}

func DecodeCommandPayload(data []byte) (CommandPayload, error) {
	decoder := newBinaryDecoder(data)
	if magic := decoder.uint32(); magic != commandPayloadMagic {
		return CommandPayload{}, fmt.Errorf("invalid Wire v2 command payload magic")
	}
	if version := decoder.uint16(); version != commandPayloadVersion {
		return CommandPayload{}, fmt.Errorf("unsupported command payload version %d", version)
	}
	positionalCount := decoder.uint16()
	if positionalCount > maxCommandArguments {
		return CommandPayload{}, fmt.Errorf("positional argument count %d exceeds maximum", positionalCount)
	}
	payload := CommandPayload{
		Fields: make(map[string]string),
	}
	if positionalCount > 0 {
		payload.Positionals = make([]string, 0, positionalCount)
	}
	for range positionalCount {
		value := decoder.string()
		if value == "" || strings.ContainsAny(value, " \t\r\n") {
			return CommandPayload{}, fmt.Errorf("invalid positional command argument %q", value)
		}
		payload.Positionals = append(payload.Positionals, value)
	}
	fieldCount := decoder.uint16()
	if fieldCount > maxCommandArguments {
		return CommandPayload{}, fmt.Errorf("field count %d exceeds maximum", fieldCount)
	}
	for range fieldCount {
		key, value := decoder.string(), decoder.string()
		if !validFieldName(key) {
			return CommandPayload{}, fmt.Errorf("invalid command field %q", key)
		}
		if _, duplicate := payload.Fields[key]; duplicate {
			return CommandPayload{}, fmt.Errorf("duplicate command field %q", key)
		}
		payload.Fields[key] = value
		payload.FieldOrder = append(payload.FieldOrder, key)
	}
	if err := decoder.finish(); err != nil {
		return CommandPayload{}, err
	}
	return payload, nil
}

func RenderCommand(command Command, payload CommandPayload) (string, error) {
	if !command.valid() || command == CommandNegotiate {
		return "", fmt.Errorf("invalid application command %s", command)
	}
	keys := append([]string(nil), payload.FieldOrder...)
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		seen[key] = struct{}{}
	}
	for key := range payload.Fields {
		if !validFieldName(key) {
			return "", fmt.Errorf("invalid command field %q", key)
		}
		if _, ordered := seen[key]; !ordered {
			keys = append(keys, key)
		}
	}
	if len(payload.FieldOrder) == 0 {
		sort.Strings(keys)
	}
	parts := make([]string, 0, 1+len(payload.Positionals)+len(keys))
	parts = append(parts, command.String())
	parts = append(parts, payload.Positionals...)
	_, hasEventID := payload.Fields["event_id"]
	tagged := hasEventID && (command == CommandPublish || command == CommandTxnPublish)
	for _, key := range keys {
		value := payload.Fields[key]
		if tagged {
			switch key {
			case "message":
				continue
			case "metadata":
				if _, duplicate := payload.Fields["metadata_b64"]; duplicate {
					return "", fmt.Errorf("event publish has two metadata fields")
				}
				parts = append(parts, "metadata_b64="+base64.RawURLEncoding.EncodeToString([]byte(value)))
				continue
			}
			if strings.ContainsAny(value, " \t\r\n") {
				return "", fmt.Errorf("invalid whitespace in event publish field %q", key)
			}
		}
		parts = append(parts, key+"="+value)
	}
	if tagged {
		if message, ok := payload.Fields["message"]; ok {
			parts = append(parts, "message="+message)
		}
	}
	return strings.Join(parts, " "), nil
}

func IsCommandPayload(data []byte) bool {
	return len(data) >= 6 && binary.BigEndian.Uint32(data[:4]) == commandPayloadMagic &&
		binary.BigEndian.Uint16(data[4:6]) == commandPayloadVersion
}

func validFieldName(value string) bool {
	if value == "" {
		return false
	}
	for index, char := range value {
		if (char >= 'a' && char <= 'z') || char == '_' ||
			(index > 0 && ((char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9'))) {
			continue
		}
		return false
	}
	return true
}
