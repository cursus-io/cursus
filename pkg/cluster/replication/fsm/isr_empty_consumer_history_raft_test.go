package fsm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication"
	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

type consumerEmptyISRRaftApplier struct{ raft *raft.Raft }

func (a consumerEmptyISRRaftApplier) IsLeader() bool { return a.raft.State() == raft.Leader }
func (a consumerEmptyISRRaftApplier) ApplyCommand(prefix string, payload []byte) error {
	future := a.raft.Apply(append([]byte(prefix+":"), payload...), 5*time.Second)
	if err := future.Error(); err != nil {
		return err
	}
	if err, ok := future.Response().(error); ok {
		return err
	}
	return nil
}

// This test drives the real ISR worker and three Raft members. Transport is
// in-memory and catch-up pages are delivered through the checked source and
// receiver APIs. No fabricated empty-ISR quorum command is submitted.
func TestConsumerEmptyISRAutomaticQuorumWithRealRaft(t *testing.T) {
	states, reopen, catchUp, delayedCalls := fsm.ConsumerEmptyISRRaftTestFixtures(t)
	key := func(partition int) string { return fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition) }
	expected2 := states[0].GetPartitionMetadata(key(2)).CommittedHWM
	expected3 := states[0].GetPartitionMetadata(key(3)).CommittedHWM
	awaitTimeout := 30 * time.Second
	if expected2 > 1000 {
		awaitTimeout = 3 * time.Minute
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var configuration raft.Configuration
	for i := range states {
		id := fmt.Sprintf("node-%d", i+1)
		configuration.Servers = append(configuration.Servers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(id), Suffrage: raft.Voter})
	}
	type member struct {
		config    *raft.Config
		store     *raft.InmemStore
		snapshots *raft.InmemSnapshotStore
		transport *raft.InmemTransport
		raft      *raft.Raft
		manager   *replication.ISRManager
		leader    bool
	}
	members := make([]member, len(states))
	t.Cleanup(func() {
		cancel()
		for i := range members {
			m := &members[i]
			if m.manager != nil {
				m.manager.Stop()
			}
			if m.raft != nil {
				_ = m.raft.Shutdown().Error()
			}
			if m.transport != nil {
				_ = m.transport.Close()
			}
		}
	})
	for i := range members {
		m := &members[i]
		m.config = raft.DefaultConfig()
		m.config.LocalID = configuration.Servers[i].ID
		m.config.LogOutput = io.Discard
		m.config.HeartbeatTimeout = 300 * time.Millisecond
		m.config.ElectionTimeout = 300 * time.Millisecond
		m.config.LeaderLeaseTimeout = 150 * time.Millisecond
		m.config.CommitTimeout = 30 * time.Millisecond
		m.store = raft.NewInmemStore()
		m.snapshots = raft.NewInmemSnapshotStore()
		_, m.transport = raft.NewInmemTransport(configuration.Servers[i].Address)
		require.NoError(t, raft.BootstrapCluster(m.config, m.store, m.store, m.snapshots, m.transport, configuration))
	}
	connect := func() {
		for i := range members {
			for j := range members {
				if i != j {
					members[i].transport.Connect(configuration.Servers[j].Address, members[j].transport)
				}
			}
		}
	}
	connect()
	start := func(i int) {
		m := &members[i]
		var err error
		m.raft, err = raft.NewRaft(m.config, states[i], m.store, m.store, m.snapshots, m.transport)
		require.NoError(t, err)
		m.manager = replication.NewISRManager(ctx, states[i], string(m.config.LocalID), 5*time.Second, consumerEmptyISRRaftApplier{m.raft}, 2)
		for _, server := range configuration.Servers {
			m.manager.UpdateHeartbeat(string(server.ID))
		}
		m.manager.Start()
		m.leader = false
	}
	for i := range members {
		start(i)
	}
	var maxHeartbeat time.Duration
	drive := func() int {
		leader := -1
		for i := range members {
			m := &members[i]
			isLeader := m.raft.State() == raft.Leader
			if isLeader != m.leader {
				m.manager.SetLeader(isLeader)
				m.leader = isLeader
			}
			if isLeader {
				leader = i
			}
			for _, server := range configuration.Servers {
				m.manager.UpdateHeartbeat(string(server.ID))
			}
		}
		if leader < 0 {
			return leader
		}
		for i := range members {
			started := time.Now()
			proofs := members[i].manager.BuildCatchupProofs()
			maxHeartbeat = max(maxHeartbeat, time.Since(started))
			if err := members[leader].manager.SubmitCatchupProofs(string(configuration.Servers[i].ID), proofs); err != nil {
				t.Logf("heartbeat proof deferred: %v", err)
			}
		}
		return leader
	}
	awaitISR := func(partition, minimum int) {
		require.Eventually(t, func() bool {
			if drive() < 0 {
				return false
			}
			for _, state := range states {
				if len(state.GetPartitionMetadata(key(partition)).ISR) < minimum {
					return false
				}
			}
			return true
		}, awaitTimeout, 100*time.Millisecond, "partition %d did not recover %d replicas", partition, minimum)
	}
	awaitISR(2, 2)
	require.NotContains(t, states[0].GetPartitionMetadata(key(2)).ISR, "node-2")
	// Repeatedly restart the lagging member while recovery is underway. Its old
	// registration cannot vote; the restarted member must catch up normally.
	lagging := &members[1]
	for restart := 1; restart <= 2; restart++ {
		lagging.manager.Stop()
		require.NoError(t, lagging.raft.Shutdown().Error())
		_ = lagging.transport.Close()
		reopen(1)
		_, lagging.transport = raft.NewInmemTransport(configuration.Servers[1].Address)
		connect()
		start(1)
		require.Eventually(t, func() bool { return drive() >= 0 }, 10*time.Second, 100*time.Millisecond)
		leader := drive()
		require.GreaterOrEqual(t, leader, 0)
		registration := states[leader].GetBroker("node-2")
		require.NotNil(t, registration)
		previousEpoch := registration.IncarnationEpoch
		registration.IncarnationID = fmt.Sprintf("node-2-restarted-during-recovery-%d", restart)
		registration.LifecycleProtocol = fsm.BrokerProtocolVersionCurrent
		payload, err := json.Marshal(registration)
		require.NoError(t, err)
		require.NoError(t, (consumerEmptyISRRaftApplier{members[leader].raft}).ApplyCommand("REGISTER", payload))
		require.Eventually(t, func() bool {
			drive()
			for _, state := range states {
				current := state.GetBroker("node-2")
				if current.IncarnationID != registration.IncarnationID || current.IncarnationEpoch != previousEpoch+1 {
					return false
				}
			}
			return true
		}, 10*time.Second, 100*time.Millisecond)
		for _, state := range states {
			require.NotContains(t, state.GetPartitionMetadata(key(2)).ISR, "node-2")
			require.Equal(t, expected2, state.GetPartitionMetadata(key(2)).CommittedHWM)
		}
	}
	readmit := func(partition int) {
		awaitISR(partition, 2)
		meta := states[0].GetPartitionMetadata(key(partition))
		for i, server := range configuration.Servers {
			if !slices.Contains(meta.ISR, string(server.ID)) {
				proof := catchUp(partition, i)
				leader := drive()
				require.GreaterOrEqual(t, leader, 0)
				require.NoError(t, members[leader].manager.SubmitCatchupProofs(proof.BrokerID, []fsm.ISRCatchupProof{proof}))
			}
		}
		awaitISR(partition, 3)
	}
	readmit(2)
	readmit(3)
	readmit(0)
	readmit(1)
	for _, state := range states {
		require.Equal(t, expected2, state.GetPartitionMetadata(key(2)).CommittedHWM)
		require.Equal(t, expected3, state.GetPartitionMetadata(key(3)).CommittedHWM)
	}
	require.Positive(t, delayedCalls())
	t.Logf("real Raft and ISR manager reached 3/3 with %d delayed storage calls and two lagging member restarts; maximum heartbeat proof preparation=%s", delayedCalls(), maxHeartbeat)
	require.Less(t, maxHeartbeat, 250*time.Millisecond)
}
