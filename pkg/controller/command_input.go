package controller

import (
	"strings"

	"github.com/cursus-io/cursus/pkg/wire"
)

type commandInput struct {
	Raw   string
	Upper string
	Name  string
	Args  map[string]string
	Err   error
}

func decodeCommandInput(raw string) commandInput {
	cmd := strings.TrimSpace(raw)
	input := commandInput{Raw: cmd, Upper: strings.ToUpper(cmd), Args: map[string]string{}}
	if cmd == "" {
		return input
	}

	separator := strings.IndexAny(cmd, " \t\r\n")
	if separator == -1 {
		input.Name = strings.ToUpper(cmd)
		return input
	}
	input.Name = strings.ToUpper(cmd[:separator])
	args := strings.TrimSpace(cmd[separator+1:])
	publish := input.Name == "PUBLISH" || input.Name == "TXN_PUBLISH"
	if publish && wire.HasPublishEventID(args) {
		_, payload, err := wire.ParseCommandText(input.Name + " " + args)
		input.Args, input.Err = payload.Fields, err
		return input
	}
	input.Args = parseKeyValueArgs(args)
	if publish {
		// Legacy parsing may read words in metadata as separate options.
		delete(input.Args, "event_id")
	}
	return input
}
