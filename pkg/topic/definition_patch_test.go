package topic

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMergeDefinitionPatchAggregateReplayEnablesPrerequisites(t *testing.T) {
	profile := true
	definition, err := MergeDefinitionPatch(DefaultDefinition("matches", nil), DefinitionPatch{AggregateReplay: &profile}, false)
	require.NoError(t, err)
	require.True(t, definition.Policy.AggregateReplay)
	require.True(t, definition.EventSourcing)
	require.True(t, definition.Idempotent)
}

func TestSnapshotRetentionRequiresEventSourcingAndReplayProfile(t *testing.T) {
	state := "state"
	_, err := MergeDefinitionPatch(DefaultDefinition("orders", nil), DefinitionPatch{SnapshotRetention: &state}, false)
	require.ErrorContains(t, err, "snapshot_retention requires event_sourcing")

	definition := DefaultDefinition("orders", nil)
	definition.EventSourcing = true
	definition, err = MergeDefinitionPatch(definition, DefinitionPatch{SnapshotRetention: &state}, false)
	require.NoError(t, err)
	require.Equal(t, state, definition.Policy.SnapshotRetention)

	aggregate := DefaultDefinition("matches", nil)
	aggregate.EventSourcing = true
	aggregate.Policy.AggregateReplay = true
	_, err = MergeDefinitionPatch(aggregate, DefinitionPatch{SnapshotRetention: &state}, false)
	require.ErrorContains(t, err, "cannot preserve aggregate_replay history")
}

func TestMergeDefinitionPatchTreatsNilAndEmptyACLAsEquivalent(t *testing.T) {
	current := DefaultDefinition("orders", nil)
	emptyACL := []string{}

	merged, err := MergeDefinitionPatch(current, DefinitionPatch{ReadACL: &emptyACL}, true)
	require.NoError(t, err)
	require.Equal(t, current.Revision, merged.Revision)
	require.Empty(t, merged.Policy.ReadACL)
}

func TestFixedHashRoutingPreservesExistingPartitionMapping(t *testing.T) {
	hash, fixed, round := PartitionerHashKey, PartitionerFixedHashKey, PartitionerRoundRobin
	current := DefaultDefinition("orders", nil)
	current.Policy.Partitioner = hash
	larger := current.Partitions + 1
	converted, err := MergeDefinitionPatch(current, DefinitionPatch{Partitioner: &fixed}, true)
	require.NoError(t, err)
	require.Equal(t, current.Revision+1, converted.Revision)
	require.Equal(t, current.Partitions, converted.Partitions)
	repeated, err := MergeDefinitionPatch(converted, DefinitionPatch{Partitioner: &fixed}, true)
	require.NoError(t, err)
	require.Equal(t, converted, repeated)
	for _, test := range []struct {
		name  string
		base  Definition
		patch DefinitionPatch
	}{
		{"resize during conversion", current, DefinitionPatch{Partitioner: &fixed, Partitions: &larger}},
		{"resize after conversion", converted, DefinitionPatch{Partitions: &larger}},
		{"remove routing lock", converted, DefinitionPatch{Partitioner: &hash}},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := MergeDefinitionPatch(test.base, test.patch, true)
			require.ErrorContains(t, err, "fixed hash routing")
			require.Equal(t, test.base, result)
		})
	}
	current.Policy.Partitioner = round
	result, err := MergeDefinitionPatch(current, DefinitionPatch{Partitioner: &fixed}, true)
	require.ErrorContains(t, err, "unchanged hash routing")
	require.Equal(t, current, result)
}
