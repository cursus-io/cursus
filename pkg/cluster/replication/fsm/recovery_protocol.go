package fsm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	SnapshotVersionProducerEpoch              = 10
	SnapshotVersionCurrent                    = 11
	SnapshotVersionCooperative                = 12
	SnapshotVersionCooperativeRuntime         = 13
	SnapshotVersionTransactionHistory         = 14
	SnapshotVersionCooperativePartitionGrowth = 15
	SnapshotVersionFailureDomainPlacement     = 16
	SnapshotVersionPartitionLocalCommits      = 17
	SnapshotVersionConsumerEmptyISR           = 19
	SnapshotVersionLegacyEpoch                = 9
	CommittedHWMVersionCurrent                = 1
)

var (
	ErrUnsupportedRecoveryProtocol        = errors.New("unsupported recovery protocol")
	ErrRecoveredPartitionAuthorityPending = errors.New("recovered partition authority pending")
)

func decodeStrictJSON(data []byte, target interface{}) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("unexpected trailing JSON value")
		}
		return err
	}
	return nil
}
