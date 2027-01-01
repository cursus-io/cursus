package fsm

import (
	"os"
	"strconv"
	"strings"
)

func sampleConsumerRecoveryProcess() consumerRecoveryProcessSample {
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return consumerRecoveryProcessSample{}
	}
	result := consumerRecoveryProcessSample{Kind: "linux_process_backing_io"}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "read_bytes:":
			result.Read = value
		case "write_bytes:":
			result.Write = value
		}
	}
	status, err := os.ReadFile("/proc/self/status")
	if err == nil {
		for _, line := range strings.Split(string(status), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 3 && fields[0] == "VmRSS:" {
				value, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					result.RSS = value * 1024
				}
			}
		}
	}
	return result
}
