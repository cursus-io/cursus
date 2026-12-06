package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	clustercontroller "github.com/cursus-io/cursus/pkg/cluster/controller"
	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
)

type clusterBrokerStatus struct {
	ID            string `json:"id"`
	Status        string `json:"status"`
	Addr          string `json:"addr"`
	ClientAddr    string `json:"client_addr,omitempty"`
	FailureDomain string `json:"failure_domain,omitempty"`
}

type clusterPartitionStatus struct {
	FailureDomainCount             *int     `json:"failure_domain_count,omitempty"`
	UnlabeledReplicas              int      `json:"unlabeled_replicas,omitempty"`
	Key                            string   `json:"key"`
	Topic                          string   `json:"topic"`
	Partition                      int      `json:"partition"`
	Leader                         string   `json:"leader"`
	LeaderEpoch                    int      `json:"leader_epoch"`
	Replicas                       []string `json:"replicas"`
	ISR                            []string `json:"isr"`
	RecoveryReplicas               []string `json:"recovery_replicas,omitempty"`
	CommittedHWM                   uint64   `json:"committed_hwm"`
	ExpectedReplicas               int      `json:"expected_replicas"`
	ActiveReplicas                 int      `json:"active_replicas"`
	InactiveReplicas               int      `json:"inactive_replicas"`
	InSyncReplicas                 int      `json:"in_sync_replicas"`
	MinInSyncReplicas              int      `json:"min_in_sync_replicas"`
	LeaderAvailable                bool     `json:"leader_available"`
	AssignmentComplete             bool     `json:"assignment_complete"`
	UnderReplicated                bool     `json:"under_replicated"`
	MinISRUnsatisfied              bool     `json:"min_isr_unsatisfied"`
	RecoveryPending                bool     `json:"recovery_pending"`
	PreferredLeader                string   `json:"preferred_leader,omitempty"`
	LeaderRebalanceEligible        bool     `json:"leader_rebalance_eligible"`
	LeaderRebalanceExclusionReason string   `json:"leader_rebalance_exclusion_reason,omitempty"`
	Healthy                        bool     `json:"healthy"`
	Reasons                        []string `json:"reasons,omitempty"`
}

type clusterStatus struct {
	FailureDomainPlacementActive  bool                     `json:"failure_domain_placement_active,omitempty"`
	InternalCredentialGeneration  string                   `json:"internal_credential_generation,omitempty"`
	RaftLeader                    string                   `json:"raft_leader"`
	RaftState                     string                   `json:"raft_state"`
	RaftAppliedIndex              uint64                   `json:"raft_applied_index"`
	RaftCommitIndex               uint64                   `json:"raft_commit_index"`
	RaftLastLogIndex              uint64                   `json:"raft_last_log_index"`
	RaftLastSnapshotIndex         uint64                   `json:"raft_last_snapshot_index"`
	RaftLastSnapshotTerm          uint64                   `json:"raft_last_snapshot_term"`
	BrokerCount                   int                      `json:"broker_count"`
	ActiveBrokers                 int                      `json:"active_brokers"`
	InactiveBrokers               int                      `json:"inactive_brokers"`
	PartitionCount                int                      `json:"partition_count"`
	Leaderless                    int                      `json:"leaderless_partitions"`
	UnderReplicated               int                      `json:"under_replicated_partitions"`
	AssignmentDeficient           int                      `json:"assignment_deficient_partitions"`
	InactiveReplicaPartitions     int                      `json:"inactive_replica_partitions"`
	InactiveReplicas              int                      `json:"inactive_replicas"`
	MinISRUnsatisfied             int                      `json:"min_isr_unsatisfied_partitions"`
	RecoveryPending               int                      `json:"recovery_pending_partitions"`
	LeaderRebalanceImbalanced     int                      `json:"leader_rebalance_imbalanced_partitions"`
	LeaderRebalanceEligible       int                      `json:"leader_rebalance_eligible_partitions"`
	LeaderRebalanceSelected       int                      `json:"leader_rebalance_selected_partitions"`
	TopicMaterializationPending   int                      `json:"topic_materialization_pending"`
	ReplicaMaterializationPending int                      `json:"replica_materialization_pending"`
	Healthy                       bool                     `json:"healthy"`
	Brokers                       []clusterBrokerStatus    `json:"brokers"`
	Partitions                    []clusterPartitionStatus `json:"partitions"`

	TopicMaterializationIssues []fsm.TopicMaterializationIssue `json:"topic_materialization_issues,omitempty"`
}

// handleListCluster processes the read-only LIST_CLUSTER command.
func (ch *CommandHandler) handleListCluster() string {
	if !ch.isDistributed() {
		return "ERROR: distribution_not_enabled"
	}
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return "ERROR: fsm_not_available"
	}

	brokers := state.GetBrokers()
	data, err := json.Marshal(brokers)
	if err != nil {
		return fmt.Sprintf("ERROR: marshal_brokers_failed reason=%q", err.Error())
	}
	return fmt.Sprintf("OK brokers=%s", string(data))
}

func (ch *CommandHandler) handleClusterStatus() string {
	if !ch.isDistributed() {
		return "ERROR: distribution_required command=CLUSTER_STATUS"
	}
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return "ERROR: fsm_not_available command=CLUSTER_STATUS"
	}

	defaultMinISR := 1
	if ch.Config != nil {
		defaultMinISR = ch.Config.MinInSyncReplicas
	}
	_ = state.ReconcileReplicaMaterializations(ch.Cluster.BrokerID())
	maxLeaderMoves := config.DefaultLeaderRebalanceMaxMovesPerCycle
	if ch.Config != nil {
		maxLeaderMoves = ch.Config.LeaderRebalanceMaxMovesPerCycle
	}
	status := buildClusterStatusWithLeaderRebalance(state, ch.Cluster.RaftManager.GetLeaderAddress(), defaultMinISR, maxLeaderMoves)
	if ch.Config != nil {
		status.InternalCredentialGeneration = ch.Config.InternalAuthGeneration
	}
	if provider, ok := ch.Cluster.RaftManager.(interface {
		GetRaftStatus() (replication.RaftStatus, error)
	}); ok {
		raftStatus, err := provider.GetRaftStatus()
		if err != nil {
			status.RaftState = "unavailable"
		} else {
			status.RaftState = raftStatus.State
			status.RaftAppliedIndex = raftStatus.AppliedIndex
			status.RaftCommitIndex = raftStatus.CommitIndex
			status.RaftLastLogIndex = raftStatus.LastLogIndex
			status.RaftLastSnapshotIndex = raftStatus.LastSnapshotIndex
			status.RaftLastSnapshotTerm = raftStatus.LastSnapshotTerm
		}
	}
	data, err := json.Marshal(status)
	if err != nil {
		return fmt.Sprintf("ERROR: marshal_cluster_status_failed reason=%q", err.Error())
	}
	return "OK cluster=" + string(data)
}

func buildClusterStatus(state *fsm.BrokerFSM, raftLeader string, defaultMinISR int) clusterStatus {
	return buildClusterStatusWithLeaderRebalance(state, raftLeader, defaultMinISR, config.DefaultLeaderRebalanceMaxMovesPerCycle)
}

func buildClusterStatusWithLeaderRebalance(state *fsm.BrokerFSM, raftLeader string, defaultMinISR, maxLeaderMoves int) clusterStatus {
	status := clusterStatus{RaftLeader: raftLeader, FailureDomainPlacementActive: state.FailureDomainPlacementEnabled()}
	brokers := state.GetBrokers()
	brokerDomains := make(map[string]string, len(brokers))
	sort.Slice(brokers, func(i, j int) bool { return brokers[i].ID < brokers[j].ID })
	for _, broker := range brokers {
		isActive := strings.EqualFold(broker.Status, "active")
		if isActive {
			status.ActiveBrokers++
		} else {
			status.InactiveBrokers++
		}
		status.Brokers = append(status.Brokers, clusterBrokerStatus{
			ID: broker.ID, Status: broker.Status, Addr: broker.Addr, ClientAddr: broker.ClientAddr, FailureDomain: broker.FailureDomain,
		})
		if broker.FailureDomain != "" {
			brokerDomains[broker.ID] = broker.FailureDomain
		}
	}
	status.BrokerCount = len(status.Brokers)

	topology := state.EvaluateTopology(defaultMinISR)
	status.PartitionCount = topology.PartitionCount
	status.Leaderless = topology.Offline
	status.UnderReplicated = topology.UnderReplicated
	status.AssignmentDeficient = topology.AssignmentDeficient
	status.InactiveReplicaPartitions = topology.InactiveReplicaPartitions
	status.InactiveReplicas = topology.InactiveReplicas
	status.MinISRUnsatisfied = topology.MinISRUnsatisfied
	status.RecoveryPending = topology.RecoveryPending
	status.TopicMaterializationIssues = state.TopicMaterializationIssues()
	status.TopicMaterializationPending = len(status.TopicMaterializationIssues)
	status.ReplicaMaterializationPending = len(state.ReplicaMaterializationIssues())
	status.Healthy = topology.Healthy && status.TopicMaterializationPending == 0 && status.ReplicaMaterializationPending == 0
	rebalance := clustercontroller.PlanPreferredLeaderRebalance(state.GetLeaderRebalanceSnapshot(), maxLeaderMoves)
	status.LeaderRebalanceImbalanced = rebalance.ImbalancedPartitions
	status.LeaderRebalanceEligible = rebalance.EligiblePartitions
	status.LeaderRebalanceSelected = len(rebalance.Candidates)
	rebalanceByKey := make(map[string]clustercontroller.LeaderRebalancePartition, len(rebalance.Partitions))
	for _, partition := range rebalance.Partitions {
		rebalanceByKey[partition.Key] = partition
	}
	for _, partition := range topology.Partitions {
		partitionStatus := clusterPartitionStatus{
			Key: partition.Key, Topic: partition.Topic, Partition: partition.Partition,
			Leader: partition.Leader, LeaderEpoch: partition.LeaderEpoch,
			Replicas: append([]string(nil), partition.Replicas...), ISR: append([]string(nil), partition.ISR...),
			RecoveryReplicas: append([]string(nil), partition.RecoveryReplicas...),
			CommittedHWM:     partition.CommittedHWM,
			ExpectedReplicas: partition.ExpectedReplicas, ActiveReplicas: partition.ActiveReplicas,
			InactiveReplicas: partition.InactiveReplicas,
			InSyncReplicas:   partition.InSyncReplicas, MinInSyncReplicas: partition.MinInSyncReplicas,
			LeaderAvailable: partition.LeaderAvailable, AssignmentComplete: partition.AssignmentComplete,
			UnderReplicated: partition.UnderReplicated, MinISRUnsatisfied: partition.MinISRUnsatisfied,
			RecoveryPending: partition.RecoveryPending,
			Healthy:         partition.Healthy, Reasons: append([]string(nil), partition.Reasons...),
		}
		if len(brokerDomains) > 0 {
			domains := make(map[string]struct{}, len(partition.Replicas))
			for _, replica := range partition.Replicas {
				if domain := brokerDomains[replica]; domain != "" {
					domains[domain] = struct{}{}
				} else {
					partitionStatus.UnlabeledReplicas++
				}
			}
			count := len(domains)
			partitionStatus.FailureDomainCount = &count
		}
		if assessment, found := rebalanceByKey[partition.Key]; found {
			partitionStatus.PreferredLeader = assessment.PreferredLeader
			partitionStatus.LeaderRebalanceEligible = assessment.Eligible
			if !assessment.Eligible {
				partitionStatus.LeaderRebalanceExclusionReason = string(assessment.Reason)
			}
		}
		status.Partitions = append(status.Partitions, partitionStatus)
	}
	return status
}

func (ch *CommandHandler) handleElectLeader(cmd string, ctx ...*ClientContext) string {
	requestCtx := firstClientContext(ctx).RequestContext()
	if !ch.isDistributed() {
		return "ERROR: distribution_required command=ELECT_LEADER"
	}
	if resp, forwarded, _ := ch.isLeaderAndForwardContext(requestCtx, cmd); forwarded {
		return resp
	}

	args := parseKeyValueArgs(cmd[len("ELECT_LEADER "):])
	topicName := strings.TrimSpace(args["topic"])
	if topicName == "" {
		return "ERROR: missing_topic command=ELECT_LEADER"
	}
	partition, err := strconv.Atoi(args["partition"])
	if err != nil || partition < 0 {
		return "ERROR: invalid_partition command=ELECT_LEADER"
	}
	brokerID := strings.TrimSpace(args["broker"])
	if brokerID == "" {
		return "ERROR: missing_broker command=ELECT_LEADER"
	}

	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return "ERROR: fsm_not_available command=ELECT_LEADER"
	}
	metadata, definition := state.GetLeaderElectionState(topicName, partition)
	if metadata == nil {
		return fmt.Sprintf("ERROR: partition_not_found topic=%s partition=%d", topicName, partition)
	}
	if definition == nil {
		return fmt.Sprintf("ERROR: topic_not_found topic=%s", topicName)
	}

	result, err := ch.applyAndWaitContext(requestCtx, "LEADER_ELECTION", map[string]interface{}{
		"topic":                        topicName,
		"partition":                    partition,
		"broker":                       brokerID,
		"expected_leader_epoch":        metadata.LeaderEpoch,
		"topology_fence_version":       fsm.LeaderElectionTopologyFenceVersionCurrent,
		"expected_lifecycle_epoch":     metadata.LifecycleEpoch,
		"expected_definition_revision": definition.Revision,
		"expected_replicas":            append([]string(nil), metadata.Replicas...),
		"expected_topic_instance_id":   definition.InstanceID,
	})
	if err != nil {
		return fmt.Sprintf("ERROR: leader_election_rejected topic=%s partition=%d broker=%s reason=%q", topicName, partition, brokerID, err.Error())
	}

	election, ok := result.(fsm.LeaderElectionResult)
	if !ok {
		updated, current := state.GetLeaderElectionState(topicName, partition)
		if updated == nil || current == nil || current.InstanceID != definition.InstanceID || updated.Leader != brokerID {
			return fmt.Sprintf("ERROR: leader_election_result_unavailable topic=%s partition=%d", topicName, partition)
		}
		election = fsm.LeaderElectionResult{
			Topic: topicName, Partition: partition, PreviousLeader: metadata.Leader,
			Leader: updated.Leader, LeaderEpoch: updated.LeaderEpoch, Changed: metadata.Leader != updated.Leader,
		}
	}
	return fmt.Sprintf(
		"OK topic=%s partition=%d previous_leader=%s leader=%s leader_epoch=%d changed=%t",
		election.Topic, election.Partition, election.PreviousLeader, election.Leader, election.LeaderEpoch, election.Changed,
	)
}

func (ch *CommandHandler) handleReassignPartition(cmd string, ctx ...*ClientContext) string {
	requestCtx := firstClientContext(ctx).RequestContext()
	if !ch.isDistributed() {
		return "ERROR: distribution_required command=REASSIGN_PARTITION"
	}
	if resp, forwarded, _ := ch.isLeaderAndForwardContext(requestCtx, cmd); forwarded {
		return resp
	}
	args := parseKeyValueArgs(cmd[len("REASSIGN_PARTITION "):])
	topicName := strings.TrimSpace(args["topic"])
	partition, err := strconv.Atoi(args["partition"])
	if topicName == "" || err != nil || partition < 0 {
		return "ERROR: invalid_partition_identity command=REASSIGN_PARTITION"
	}
	target := splitCSV(args["replicas"])
	if len(target) == 0 {
		return "ERROR: missing_replicas command=REASSIGN_PARTITION"
	}
	state := ch.Cluster.RaftManager.GetFSM()
	if state == nil {
		return "ERROR: fsm_not_available command=REASSIGN_PARTITION"
	}
	key := fmt.Sprintf("%s-%d", topicName, partition)
	metadata := state.GetPartitionMetadata(key)
	if metadata == nil {
		return fmt.Sprintf("ERROR: partition_not_found topic=%s partition=%d", topicName, partition)
	}
	// The durable command uses strict decoding and has no request ID.
	applier, ok := ch.Cluster.RaftManager.(interface {
		ApplyCommandContext(context.Context, string, []byte) error
	})
	if !ok {
		return "ERROR: raft_apply_failed command=REASSIGN_PARTITION reason=context_apply_unavailable"
	}
	payload, err := json.Marshal(fsm.ReplicaReassignmentCommand{
		Topic: topicName, Partition: partition, LifecycleEpoch: metadata.LifecycleEpoch,
		Leader: metadata.Leader, LeaderEpoch: metadata.LeaderEpoch,
		ExpectedReplicas: metadata.Replicas, TargetReplicas: target,
	})
	if err == nil {
		applyCtx, cancel := context.WithTimeout(requestCtx, DefaultFSMApplyTimeout)
		defer cancel()
		err = applier.ApplyCommandContext(applyCtx, "REPLICA_REASSIGN", payload)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Sprintf("ERROR: replica_reassignment_outcome_unknown topic=%s partition=%d reason=%q", topicName, partition, err.Error())
	}
	if err != nil {
		return fmt.Sprintf("ERROR: replica_reassignment_rejected topic=%s partition=%d reason=%q", topicName, partition, err.Error())
	}
	return fmt.Sprintf("OK topic=%s partition=%d replicas=%s", topicName, partition, strings.Join(target, ","))
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if part = strings.TrimSpace(part); part != "" {
			result = append(result, part)
		}
	}
	return result
}
