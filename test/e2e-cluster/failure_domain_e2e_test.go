package e2e_cluster

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/require"
)

type failureDomainStatus struct {
	Active  bool `json:"failure_domain_placement_active"`
	Brokers []struct {
		FailureDomain string `json:"failure_domain"`
	} `json:"brokers"`
	Partitions []struct {
		Topic              string `json:"topic"`
		FailureDomainCount int    `json:"failure_domain_count"`
		MinISR             int    `json:"min_in_sync_replicas"`
	} `json:"partitions"`
}

func readFailureDomainStatus(addr string) (failureDomainStatus, error) {
	var status failureDomainStatus
	client := e2e.NewBrokerClient([]string{addr})
	defer client.Close()
	response, err := client.SendCommand("", "CLUSTER_STATUS", 3*time.Second)
	if err != nil {
		return status, err
	}
	payload, ok := strings.CutPrefix(response, "OK cluster=")
	if !ok {
		return status, fmt.Errorf("unexpected cluster status: %s", response)
	}
	err = json.Unmarshal([]byte(payload), &status)
	return status, err
}

func TestAcknowledgedWritesSurviveFailureDomainLoss(t *testing.T) {
	if os.Getenv("RUN_E2E_ACK_FAULTS") != "1" {
		t.Skip("set RUN_E2E_ACK_FAULTS=1 for isolated failure domain loss")
	}
	journal := newAckFaultJournal(t)
	domains := []string{"az-a", "az-b", "az-c"}
	ctx := newAckFaultClusterSource(t, "ack-domain-loss", false, "", domains...)
	topic := ctx.GetTopic()
	addrs := ctx.GetBrokerAddrs()
	state := waitAckFaultState(t, topic, []int{1, 2, 3}, "", 3)
	leader := coordinatorNode(t, state.Leader)
	status, err := readFailureDomainStatus(addrs[leader-1])
	require.NoError(t, err)
	require.True(t, status.Active)
	observed := make([]string, 0, len(status.Brokers))
	for _, broker := range status.Brokers {
		observed = append(observed, broker.FailureDomain)
	}
	require.ElementsMatch(t, domains, observed)
	var found bool
	for _, partition := range status.Partitions {
		if partition.Topic == topic {
			require.Equal(t, 3, partition.FailureDomainCount)
			require.Equal(t, 2, partition.MinISR)
			found = true
		}
	}
	require.True(t, found, "cluster status must include the placed partition")

	const producer = "domain-loss-producer"
	publishAckFaultEventually(t, journal, topic, leader, ackFaultMessage(producer, 1))
	captureAckFaultMetrics(t, journal, "before-domain-loss")
	fault := time.Now()
	ackFaultDocker(t, "kill", "--signal=KILL", ackFaultContainer(leader))
	require.Equal(t, "false", ackFaultDocker(t, "inspect", "--format", "{{.State.Running}}", ackFaultContainer(leader)))
	peers := ackFaultOtherNodes(leader)
	next := waitAckFaultState(t, topic, peers, state.Leader, 2)
	require.Greater(t, next.LeaderEpoch, state.LeaderEpoch)
	survivingLeader := coordinatorNode(t, next.Leader)
	publishAckFaultEventually(t, journal, topic, survivingLeader, ackFaultMessage(producer, 2))
	journal.record("domain_loss_write_recovered", map[string]any{
		"domain": domains[leader-1], "elapsed_ms": time.Since(fault).Milliseconds(),
	})
	const group = "domain-loss-readers"
	coordinator, generation, member := joinRecoveryGroup(t, []string{addrs[peers[0]-1], addrs[peers[1]-1]}, topic, group)
	defer coordinator.Close()
	reader := e2e.NewBrokerClient([]string{addrs[survivingLeader-1]})
	defer reader.Close()
	var payloads []string
	for len(payloads) < 2 {
		batch, _, err := reader.ConsumeMessagesAtOffsetWithOffsets(topic, 0, uint64(len(payloads)), group, member, generation, 5*time.Second)
		require.NoError(t, err)
		require.NotEmpty(t, batch)
		payloads = append(payloads, batch...)
	}
	require.Equal(t, []string{ackFaultMessage(producer, 1).Payload, ackFaultMessage(producer, 2).Payload}, payloads)

	restarted := time.Now()
	ackFaultDocker(t, "start", ackFaultContainer(leader))
	waitAckFaultState(t, topic, []int{1, 2, 3}, "", 3)
	journal.record("domain_loss_isr_recovered", map[string]any{"elapsed_ms": time.Since(restarted).Milliseconds()})
	verifyAckFaultRecovery(t, ctx, journal)
}
