package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/protocol"
)

func (cc *ClusterController) BrokerIncarnationID() string {
	if discovery, ok := cc.Discovery.(interface{ BrokerIncarnationID() string }); ok {
		return discovery.BrokerIncarnationID()
	}
	return ""
}

func (cc *ClusterController) exchangeCommitEvidence(ctx context.Context, address string, request partitioncommit.WitnessRequest) (string, error) {
	payload, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	reply, err := cc.Router.forwardWithTimeoutContext(ctx, address, "REPLICATE_COMMIT_EVIDENCE payload="+string(payload))
	if err == nil && request.Recovery != nil && request.Recovery.Operation != partitioncommit.RecoveryProbe {
		metrics.RecordRecoveryBytes(metrics.RecoveryPartitionCommit, metrics.RecoveryTransferBytes, int64(len(payload))+int64(len(reply)))
	}
	return reply, err
}

func (cc *ClusterController) ForwardCommitEvidence(ctx context.Context, address string, request partitioncommit.WitnessRequest) error {
	reply, err := cc.exchangeCommitEvidence(ctx, address, request)
	if err != nil {
		return fmt.Errorf("replicate commit evidence to %s: %w", request.Target.ID, err)
	}
	if rejected, ok := protocol.ParseErrorResponse(reply); ok && rejected.Code == protocol.CommitEvidencePrefixRetired {
		if start, err := strconv.ParseUint(rejected.Fields["first_offset"], 10, 64); err == nil && start > request.Evidence.Boundary.Start {
			return &partitioncommit.RetiredPrefixError{FirstOffset: start}
		}
	}
	if reply != "OK" {
		return fmt.Errorf("replica %s rejected commit evidence: %s", request.Target.ID, reply)
	}
	return nil
}

func (cc *ClusterController) ExchangeCommitRecovery(ctx context.Context, address string, request partitioncommit.WitnessRequest) (partitioncommit.RecoveryReply, error) {
	var result partitioncommit.RecoveryReply
	reply, err := cc.exchangeCommitEvidence(ctx, address, request)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal([]byte(reply), &result); err != nil {
		return result, fmt.Errorf("replica %s rejected partition recovery: %s", request.Target.ID, reply)
	}
	return result, nil
}
