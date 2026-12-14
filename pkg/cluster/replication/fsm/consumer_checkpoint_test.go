package fsm

import (
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/stretchr/testify/require"
)

func TestConsumerCheckpointTopologyRequiresCommittedMatchingCut(t *testing.T) {
	const offsets = config.ConsumerOffsetsTopicName
	state := BrokerFSMState{
		TopicState: map[string]*topic.Definition{offsets: {Name: offsets, Partitions: 2, LifecycleEpoch: 7}},
		PartitionMetadata: map[string]*PartitionMetadata{
			offsets + "-0": {CommittedHWM: 11, CommittedHWMKnown: true, LifecycleEpoch: 7},
			offsets + "-1": {CommittedHWM: 8, CommittedHWMKnown: true, LifecycleEpoch: 7},
		},
		ConsumerRecovery: &coordinator.ConsumerRecoveryEnvelope{
			Version:            coordinator.ConsumerRecoveryCheckpointVersion,
			ReplayStartOffsets: []uint64{10, 8},
			SourcePartitions:   map[string][]int{"workers": {0, 1}},
		},
	}
	require.NoError(t, validateConsumerRecoveryCheckpointTopology(state))
	state.ConsumerRecovery.ReplayStartOffsets[1] = 9
	require.ErrorContains(t, validateConsumerRecoveryCheckpointTopology(state), "not committed")
	state.ConsumerRecovery.ReplayStartOffsets = []uint64{10}
	require.ErrorContains(t, validateConsumerRecoveryCheckpointTopology(state), "do not match")
	state.ConsumerRecovery.ReplayStartOffsets = []uint64{10, 8}
	state.ConsumerRecovery.SourcePartitions["workers"] = []int{2}
	require.ErrorContains(t, validateConsumerRecoveryCheckpointTopology(state), "outside restored topology")
}
