package controller

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
)

func (cc *ClusterController) BrokerIncarnationID() string {
	if discovery, ok := cc.Discovery.(interface{ BrokerIncarnationID() string }); ok {
		return discovery.BrokerIncarnationID()
	}
	return ""
}

func (cc *ClusterController) ForwardCommitEvidence(ctx context.Context, address string, request partitioncommit.WitnessRequest) error {
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}
	reply, err := cc.Router.forwardWithTimeoutContext(ctx, address, "REPLICATE_COMMIT_EVIDENCE payload="+string(payload))
	if err != nil {
		return fmt.Errorf("replicate commit evidence to %s: %w", request.Target.ID, err)
	}
	if reply != "OK" {
		return fmt.Errorf("replica %s rejected commit evidence: %s", request.Target.ID, reply)
	}
	return nil
}
