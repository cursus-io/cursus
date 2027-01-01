package fsm

import (
	"fmt"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
)

// A checkpoint can only skip records through cuts contained in the same
// restored topology. Later snapshots may advance the HWMs but never move the
// original cuts beyond the committed log.
func validateConsumerRecoveryCheckpointTopology(state BrokerFSMState) error {
	recovery := state.ConsumerRecovery
	if recovery == nil || recovery.Version != coordinator.ConsumerRecoveryCheckpointVersion {
		return nil
	}
	definition := state.TopicState[config.ConsumerOffsetsTopicName]
	if definition == nil || definition.Partitions <= 0 || len(recovery.ReplayStartOffsets) != definition.Partitions {
		return fmt.Errorf("consumer checkpoint partition cuts do not match restored offsets topology")
	}
	for partition, cut := range recovery.ReplayStartOffsets {
		key := fmt.Sprintf("%s-%d", config.ConsumerOffsetsTopicName, partition)
		metadata := state.PartitionMetadata[key]
		if metadata == nil || !metadata.CommittedHWMKnown || metadata.LifecycleEpoch != definition.LifecycleEpoch || cut > metadata.CommittedHWM {
			return fmt.Errorf("consumer checkpoint cut is not committed in restored partition %d", partition)
		}
	}
	for group, partitions := range recovery.SourcePartitions {
		for _, partition := range partitions {
			if partition >= definition.Partitions {
				return fmt.Errorf("consumer checkpoint source partition for %q is outside restored topology", group)
			}
		}
	}
	return nil
}
