package controller

import (
	"strings"
	"testing"
)

func TestDecodeCommandInput(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantName  string
		wantArgs  map[string]string
		wantError bool
	}{
		{name: "empty", raw: "  ", wantArgs: map[string]string{}},
		{name: "exact", raw: "list", wantName: "LIST", wantArgs: map[string]string{}},
		{name: "arguments", raw: "  metadata   topic=orders partition=1  ", wantName: "METADATA", wantArgs: map[string]string{"topic": "orders", "partition": "1"}},
		{name: "tab separator", raw: "METADATA\ttopic=orders", wantName: "METADATA", wantArgs: map[string]string{"topic": "orders"}},
		{name: "message", raw: "PUBLISH topic=orders message=hello world", wantName: "PUBLISH", wantArgs: map[string]string{"topic": "orders", "message": "hello world"}},
		{
			name:     "publish message mentions event ID",
			raw:      "PUBLISH topic=orders topic=latest trace-id=one message=hello event_id=literal",
			wantName: "PUBLISH",
			wantArgs: map[string]string{"topic": "latest", "trace-id": "one", "message": "hello event_id=literal"},
		},
		{
			name:     "transaction publish metadata mentions event ID",
			raw:      "TXN_PUBLISH topic=orders trace-id=one metadata=note event_id=literal message=hello",
			wantName: "TXN_PUBLISH",
			wantArgs: map[string]string{"topic": "orders", "trace-id": "one", "metadata": "note", "message": "hello"},
		},
		{
			name:      "actual event ID retains strict validation",
			raw:       "PUBLISH topic=orders topic=latest event_id=real message=hello",
			wantName:  "PUBLISH",
			wantError: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := decodeCommandInput(test.raw)
			if got.Raw != strings.TrimSpace(test.raw) {
				t.Errorf("raw = %q, want %q", got.Raw, strings.TrimSpace(test.raw))
			}
			if got.Upper != strings.ToUpper(strings.TrimSpace(test.raw)) {
				t.Errorf("upper = %q, want %q", got.Upper, strings.ToUpper(strings.TrimSpace(test.raw)))
			}
			if got.Name != test.wantName {
				t.Fatalf("name = %q, want %q", got.Name, test.wantName)
			}
			if (got.Err != nil) != test.wantError {
				t.Fatalf("parse error = %v, want error: %t", got.Err, test.wantError)
			}
			if len(got.Args) != len(test.wantArgs) {
				t.Fatalf("args = %#v, want %#v", got.Args, test.wantArgs)
			}
			for key, want := range test.wantArgs {
				if got.Args[key] != want {
					t.Errorf("arg %s = %q, want %q", key, got.Args[key], want)
				}
			}
		})
	}
}
