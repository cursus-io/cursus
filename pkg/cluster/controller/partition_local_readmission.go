package controller

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/cluster/replication/partitioncommit"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/util"
)

// submitPartitionLocalReadmission is called only after applying a verified
// terminal catch-up batch. The partition leader independently verifies its
// current log cut and durably seeds the target before changing membership.
func (cc *ClusterController) submitPartitionLocalReadmission(ctx context.Context, request fsm.ReplicaCatchupRequest, witness *topic.ReplicaCatchupWitness) error {
	state := cc.RaftManager.GetFSM()
	leaderEpoch, validEpoch := util.SafeIntToUint64(request.LeaderEpoch)
	if !validEpoch || leaderEpoch == 0 || request.BrokerID != cc.BrokerID() || request.SourceBroker != request.Leader {
		return ErrPartitionLeaderFenced
	}
	if err := state.MarkReplicaCatchupVerifiedContext(ctx, request, witness); err != nil {
		return err
	}
	cmd := fsm.PartitionLocalReadmission{
		Topic: request.Topic, Partition: request.Partition, HWM: request.CommittedHWM,
		Generation: partitioncommit.Generation{
			LeaderEpoch: leaderEpoch, LifecycleEpoch: request.LifecycleEpoch, ISRRevision: request.ISRRevision,
		},
		Target: partitioncommit.Replica{ID: request.BrokerID, Incarnation: cc.BrokerIncarnationID()},
	}
	payload, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	reply, err := cc.Router.forwardWithTimeoutContext(ctx, request.SourceAddress, "PARTITION_LOCAL_READMIT payload="+string(payload))
	if err != nil {
		return err
	}
	if reply != "OK" {
		return fmt.Errorf("partition leader rejected ISR readmission: %s", reply)
	}
	return nil
}
