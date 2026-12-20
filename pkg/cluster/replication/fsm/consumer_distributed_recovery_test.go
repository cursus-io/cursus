package fsm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func distributedConsumerFixture(t *testing.T) (*BrokerFSM, []ISRCatchupProof) {
	t.Helper()
	f, _ := consumerEmptyISRQuorumFixture(t)
	delete(f.topicState, "orders")
	def := f.topicState[consumerOffsets]
	def.Partitions = 2
	first := f.partitionMetadata[consumerOffsets+"-0"]
	first.PartitionCount = 2
	second := *first
	second.Replicas = []string{"node-4", "node-5", "node-6"}
	second.RecoveryReplicas = second.Replicas
	second.Leader = "node-6"
	second.CommittedHWM = 7
	f.partitionMetadata[consumerOffsets+"-1"] = &second
	for _, id := range second.Replicas {
		f.brokers[id] = &BrokerInfo{ID: id, Status: "active", RecoveryProtocol: RecoveryProtocolVersionCurrent, ConsumerRecoveryDefaultMinISR: 2, IncarnationID: id + "-process", IncarnationEpoch: 1}
	}
	for _, broker := range f.brokers {
		broker.Addr, broker.LifecycleProtocol = broker.ID+":9001", BrokerProtocolVersionCurrent
	}
	f.consumerHistoryActivated = true
	f.consumerEmptyISRRevision, f.applied = 1, 1
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	require.NoError(t, err)
	var proofs []ISRCatchupProof
	for p, m := range metadata {
		for index, broker := range m.Replicas {
			b := f.brokers[broker]
			history := strings.Repeat(fmt.Sprintf("%x", p+1), 64)
			proofs = append(proofs, ISRCatchupProof{
				Topic: consumerOffsets, Partition: p, BrokerID: broker, IncarnationID: b.IncarnationID, IncarnationEpoch: b.IncarnationEpoch,
				CommittedHWM: m.CommittedHWM, LocalHWM: m.CommittedHWM, LocalLEO: m.CommittedHWM,
				LeaderEpoch: m.LeaderEpoch, LifecycleEpoch: m.LifecycleEpoch, RecoveryProtocol: ConsumerEmptyISRRecoveryProtocolVersion,
				RetainedPrefix:  &disk.RetainedPrefix{Version: 1, End: m.CommittedHWM, Digest: strings.Repeat(fmt.Sprintf("%x", index+4), 64), HistoryDigest: history},
				ConsumerHistory: &ConsumerEmptyISRProof{AuthorityDigest: authority, HistoryVectorDigest: history, ReplayDigest: strings.Repeat("a", 64), LocalWitnessID: strings.Repeat(fmt.Sprintf("%x", index+8), 64), PartitionOnly: true},
			})
		}
	}
	return f, proofs
}

func applyDistributedCertificate(t *testing.T, f *BrokerFSM, certificate ConsumerPartitionCertificate) interface{} {
	t.Helper()
	data, err := json.Marshal(certificate)
	require.NoError(t, err)
	return f.Apply(&raft.Log{Index: f.AppliedIndex() + 1, Data: append([]byte("CONSUMER_PARTITION_CERTIFICATE:"), data...)})
}

func distributedReplayProofs(t *testing.T, certificate ConsumerPartitionCertificate, local []ISRCatchupProof) []ISRCatchupProof {
	t.Helper()
	vector, err := certificate.historyVector()
	require.NoError(t, err)
	result := make([]ISRCatchupProof, len(local))
	for i, p := range local {
		copy := *p.ConsumerHistory
		copy.PartitionOnly, copy.HistoryVectorDigest, copy.ReplayDigest = false, vector, strings.Repeat("f", 64)
		p.ConsumerHistory = &copy
		result[i] = p
	}
	return result
}

func applyDistributedBatch(t *testing.T, f *BrokerFSM, command ConsumerDistributedRecoveryCommand) interface{} {
	t.Helper()
	data, err := json.Marshal(command)
	require.NoError(t, err)
	return f.Apply(&raft.Log{Index: f.AppliedIndex() + 1, Data: append([]byte("ISR_CONSUMER_DISTRIBUTED_RECOVER:"), data...)})
}

func TestConsumerDistributedRecoveryRequiresEveryPartitionQuorum(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	// Even three witnesses from the first partition cannot certify the second.
	_, ready, err := f.BuildConsumerPartitionCertificate(local[:3])
	require.NoError(t, err)
	require.False(t, ready)
	nonReplica := local[3]
	nonReplica.BrokerID, nonReplica.IncarnationID, nonReplica.IncarnationEpoch = local[0].BrokerID, local[0].IncarnationID, local[0].IncarnationEpoch
	require.Error(t, f.ValidateConsumerPartitionWitness(nonReplica))
	lagging := local[4]
	lagging.LocalLEO--
	_, ready, err = f.BuildConsumerPartitionCertificate(append(append([]ISRCatchupProof(nil), local[:4]...), lagging, nonReplica))
	require.NoError(t, err)
	require.False(t, ready)
	certificate, ready, err := f.BuildConsumerPartitionCertificate([]ISRCatchupProof{local[0], local[2], local[3], local[5]})
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	require.Error(t, f.ValidateEmptyISRRecoveryProof(local[0]), "partition-local evidence cannot promote a replica")
	proofs := distributedReplayProofs(t, certificate, local)
	_, ready, err = f.BuildConsumerDistributedRecovery(proofs[:3])
	require.NoError(t, err)
	require.False(t, ready)
	single, ready, err := f.BuildISREmptyRecoveryCommand(proofs[:3])
	require.NoError(t, err)
	require.True(t, ready)
	require.Error(t, applyEmptyISRRecovery(t, f, single).(error), "new protocol must not permit single-partition promotion")
	command, ready, err := f.BuildConsumerDistributedRecovery(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Len(t, command.Partitions, 2)
	require.Error(t, applyDistributedBatch(t, f, ConsumerDistributedRecoveryCommand{Partitions: command.Partitions[:1]}).(error))
	require.Empty(t, f.GetPartitionMetadata(consumerOffsets+"-0").ISR)
	require.Empty(t, f.GetPartitionMetadata(consumerOffsets+"-1").ISR)
	require.Nil(t, applyDistributedBatch(t, f, command))
	require.Nil(t, applyDistributedBatch(t, f, command))
	require.Equal(t, []string{"node-1", "node-2"}, f.GetPartitionMetadata(consumerOffsets+"-0").ISR)
	require.Equal(t, []string{"node-4", "node-5"}, f.GetPartitionMetadata(consumerOffsets+"-1").ISR)
	require.Equal(t, uint64(3), f.GetPartitionMetadata(consumerOffsets+"-0").CommittedHWM)
	require.Equal(t, uint64(7), f.GetPartitionMetadata(consumerOffsets+"-1").CommittedHWM)
	require.Equal(t, 8, f.GetPartitionMetadata(consumerOffsets+"-1").LeaderEpoch)
}

func TestConsumerDistributedRecoveryRejectsConflictingReplayAcrossPartitions(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	certificate, ready, err := f.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	proofs := distributedReplayProofs(t, certificate, local)
	proofs[3].ConsumerHistory.ReplayDigest = strings.Repeat("b", 64)
	_, ready, err = f.BuildConsumerDistributedRecovery(proofs)
	require.False(t, ready)
	var conflict *ConsumerEmptyISRConflictError
	require.ErrorAs(t, err, &conflict)
	data, err := json.Marshal(conflict)
	require.NoError(t, err)
	require.Nil(t, f.Apply(&raft.Log{Index: f.AppliedIndex() + 1, Data: append([]byte("CONSUMER_EMPTY_ISR_CONFLICT:"), data...)}))
	require.False(t, f.ConsumerPartitionCertificateCurrent())
	require.Empty(t, f.GetPartitionMetadata(consumerOffsets+"-0").ISR)
	require.Empty(t, f.GetPartitionMetadata(consumerOffsets+"-1").ISR)
}

func TestConsumerDistributedCertificateRejectsContradictoryLocalWitnessAfterPublication(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	certificate, ready, err := f.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	changed := local[0]
	copy := *changed.ConsumerHistory
	copy.ReplayDigest = strings.Repeat("c", 64)
	changed.ConsumerHistory = &copy
	_, ready, err = f.BuildConsumerPartitionCertificate([]ISRCatchupProof{changed})
	require.False(t, ready)
	require.ErrorContains(t, err, "conflicting")
	var conflict *ConsumerEmptyISRConflictError
	require.ErrorAs(t, err, &conflict)
}

func TestConsumerDistributedCertificateFencesRestartAndRestoresSnapshot(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	certificate, ready, err := f.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	proofs := distributedReplayProofs(t, certificate, local)
	command, ready, err := f.BuildConsumerDistributedRecovery(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	var encoded bytes.Buffer
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: &encoded}))
	restored := NewBrokerFSM(nil, nil)
	restored.SetDefaultMinISR(2)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(encoded.Bytes()))))
	require.True(t, restored.ConsumerPartitionCertificateCurrent())
	restored.brokers["node-5"].IncarnationEpoch++
	require.False(t, restored.ConsumerPartitionCertificateCurrent())
	require.Error(t, applyDistributedBatch(t, restored, command).(error))
	require.Empty(t, restored.GetPartitionMetadata(consumerOffsets+"-0").ISR)
	require.Empty(t, restored.GetPartitionMetadata(consumerOffsets+"-1").ISR)
	require.Nil(t, applyDistributedBatch(t, f, command))
}

func TestConsumerDistributedCertificateRejectsMixedCapability(t *testing.T) {
	f, _ := distributedConsumerFixture(t)
	f.consumerEmptyISRActivated = false
	f.brokers["node-6"].RecoveryProtocol = ConsumerEmptyISRRecoveryProtocolVersion - 1
	data := []byte(`CONSUMER_EMPTY_ISR_ACTIVATE:{"voters":["node-1","node-2","node-3","node-4","node-5","node-6"]}`)
	require.Error(t, f.Apply(&raft.Log{Index: 2, Data: data}).(error))
	require.False(t, f.ConsumerEmptyISREnabled())
}

func TestConsumerDistributedReadmissionsApplyAtomically(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	certificate, ready, err := f.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	proofs := distributedReplayProofs(t, certificate, local)
	command, ready, err := f.BuildConsumerDistributedRecovery(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedBatch(t, f, command))
	authority, metadata, err := f.consumerEmptyISRAuthorityLocked()
	require.NoError(t, err)
	for index := range local {
		proof := &local[index]
		proof.LeaderEpoch = metadata[proof.Partition].LeaderEpoch
		copy := *proof.ConsumerHistory
		copy.AuthorityDigest = authority
		proof.ConsumerHistory = &copy
	}
	certificate, ready, err = f.BuildConsumerPartitionCertificate([]ISRCatchupProof{local[0], local[3]})
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	proofs = distributedReplayProofs(t, certificate, []ISRCatchupProof{local[0], local[2], local[3], local[5]})
	for index := range proofs {
		proofs[index].ConsumerReadmission = true
	}
	batch, ready, err := f.BuildConsumerDistributedReadmissions(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Len(t, batch.Readmissions, 2)
	apply := func(batch ConsumerDistributedReadmissionCommand) interface{} {
		data, err := json.Marshal(batch)
		require.NoError(t, err)
		return f.Apply(&raft.Log{Index: f.AppliedIndex() + 1, Data: append([]byte("ISR_CONSUMER_DISTRIBUTED_READMIT:"), data...)})
	}
	bad := ConsumerDistributedReadmissionCommand{Readmissions: append([]ConsumerCertifiedReadmission(nil), batch.Readmissions...)}
	bad.Readmissions[1].Receiver.IncarnationEpoch++
	require.Error(t, apply(bad).(error))
	require.Len(t, f.GetPartitionMetadata(consumerOffsets+"-0").ISR, 2)
	require.Len(t, f.GetPartitionMetadata(consumerOffsets+"-1").ISR, 2)
	require.Nil(t, apply(batch))
	require.Nil(t, apply(batch))
	require.Len(t, f.GetPartitionMetadata(consumerOffsets+"-0").ISR, 3)
	require.Len(t, f.GetPartitionMetadata(consumerOffsets+"-1").ISR, 3)
}

func TestConsumerDistributedCertificateAuthorizesOnlySelectedSource(t *testing.T) {
	f, local := distributedConsumerFixture(t)
	certificate, ready, err := f.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, f, certificate))
	selected := certificate.Partitions[0][0]
	request := BootstrapBeginRequest{RecoveryAuthority: certificate.Authority, Partition: 0, FixedEnd: selected.CommittedHWM,
		Source: BootstrapProcessIdentity{BrokerID: selected.BrokerID, IncarnationID: selected.IncarnationID, IncarnationEpoch: selected.IncarnationEpoch}}
	_, ok := f.consumerPartitionSourceWitnessLocked(request)
	require.True(t, ok)
	request.Source.BrokerID = "node-3"
	_, ok = f.consumerPartitionSourceWitnessLocked(request)
	require.False(t, ok)
	request.Source = BootstrapProcessIdentity{BrokerID: selected.BrokerID, IncarnationID: selected.IncarnationID, IncarnationEpoch: selected.IncarnationEpoch}
	request.FixedEnd++
	_, ok = f.consumerPartitionSourceWitnessLocked(request)
	require.False(t, ok)
	request.FixedEnd = selected.CommittedHWM
	f.partitionMetadata[consumerOffsets+"-1"].LeaderEpoch++
	_, ok = f.consumerPartitionSourceWitnessLocked(request)
	require.False(t, ok, "a different partition's epoch also invalidates detached source authority")
}

func TestConsumerDistributedLocalWitnessDoesNotNeedNonReplicaHistory(t *testing.T) {
	fixture := consumerEmptyISRReplicaAt(t, t.TempDir(), 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy, []bool{true, false, true, false})
	f := fixture.state
	for _, id := range []string{"node-4", "node-5", "node-6"} {
		f.brokers[id] = &BrokerInfo{ID: id, Status: "active", RecoveryProtocol: RecoveryProtocolVersionCurrent, ConsumerRecoveryDefaultMinISR: 2, IncarnationID: id + "-process", IncarnationEpoch: 1}
	}
	for _, partition := range []int{1, 3} {
		meta := f.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(partition)]
		meta.Replicas, meta.Leader = []string{"node-4", "node-5", "node-6"}, "node-6"
		if len(meta.ISR) != 0 {
			meta.ISR = meta.Replicas
		}
	}
	proofs, err := f.BuildConsumerPartitionWitnesses(t.Context(), "node-1")
	require.NoError(t, err)
	require.Len(t, proofs, 1)
	require.Equal(t, 2, proofs[0].Partition)
	require.Equal(t, fixture.original[2], proofs[0].RetainedPrefix.HistoryDigest)
	require.Eventually(t, func() bool { return f.ConsumerEmptyISRProofStillLocal(proofs[0]) }, time.Second, time.Millisecond)
	require.Error(t, f.ValidateEmptyISRRecoveryProof(proofs[0]))
	f.brokers["node-1"].IncarnationEpoch++
	require.False(t, f.ConsumerEmptyISRProofStillLocal(proofs[0]))
	f.consumerPartitionWitnesses[2].pin.Release()
}

func TestConsumerRecoveryMinimumIsReplicatedAndRestorable(t *testing.T) {
	leader, local := distributedConsumerFixture(t)
	follower, _ := distributedConsumerFixture(t)
	for _, state := range []*BrokerFSM{leader, follower} {
		state.consumerEmptyISRActivated = false
		state.consumerEmptyISRMinISR = 0
		state.topicState[consumerOffsets].Policy.MinInSyncReplicas = nil
	}
	leader.SetDefaultMinISR(2)
	follower.SetDefaultMinISR(1)
	leader.brokers["node-6"].ConsumerRecoveryDefaultMinISR = 3
	// A prior-format snapshot deliberately omits future capability reports.
	preActivation, err := leader.Snapshot()
	require.NoError(t, err)
	defer preActivation.Release()
	var legacy bytes.Buffer
	require.NoError(t, preActivation.Persist(&MockSnapshotSink{Writer: &legacy}))
	require.NotContains(t, legacy.String(), "consumer_recovery_default_min_isr")
	require.NotContains(t, legacy.String(), "consumerEmptyISRMinISR")
	require.NoError(t, follower.Restore(io.NopCloser(bytes.NewReader(legacy.Bytes()))))
	for _, broker := range follower.brokers {
		require.Zero(t, broker.ConsumerRecoveryDefaultMinISR)
	}
	voters := []string{"node-1", "node-2", "node-3", "node-4", "node-5", "node-6"}
	activation, err := leader.BuildConsumerEmptyISRActivation(voters)
	require.NoError(t, err)
	data, err := json.Marshal(activation)
	require.NoError(t, err)
	log := &raft.Log{Index: 2, Data: append([]byte("CONSUMER_EMPTY_ISR_ACTIVATE:"), data...)}
	require.Nil(t, leader.Apply(log))
	require.Nil(t, follower.Apply(log))
	require.Equal(t, 3, leader.consumerEmptyISRMinISR)
	require.Equal(t, 3, follower.consumerEmptyISRMinISR)
	authority, _, err := leader.consumerEmptyISRAuthorityLocked()
	require.NoError(t, err)
	for i := range local {
		local[i].ConsumerHistory.AuthorityDigest = authority
	}
	_, ready, err := leader.BuildConsumerPartitionCertificate([]ISRCatchupProof{local[0], local[1], local[3], local[4]})
	require.NoError(t, err)
	require.False(t, ready)
	certificate, ready, err := leader.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, leader, certificate))
	require.Nil(t, applyDistributedCertificate(t, follower, certificate))
	snapshot, err := leader.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	var encoded bytes.Buffer
	require.NoError(t, snapshot.Persist(&MockSnapshotSink{Writer: &encoded}))
	restored := NewBrokerFSM(nil, nil)
	restored.SetDefaultMinISR(4)
	require.NoError(t, restored.Restore(io.NopCloser(bytes.NewReader(encoded.Bytes()))))
	require.Equal(t, 3, restored.consumerEmptyISRMinISR)
	require.True(t, restored.ConsumerPartitionCertificateCurrent())
	proofs := distributedReplayProofs(t, certificate, local)
	batch, ready, err := leader.BuildConsumerDistributedRecovery(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	for _, state := range []*BrokerFSM{leader, follower, restored} {
		require.Nil(t, applyDistributedBatch(t, state, batch))
		require.Len(t, state.GetPartitionMetadata(consumerOffsets+"-0").ISR, 3)
		require.Len(t, state.GetPartitionMetadata(consumerOffsets+"-1").ISR, 3)
	}
}

func TestConsumerRecoveryMinimumIncreaseInvalidatesCertificate(t *testing.T) {
	state, local := distributedConsumerFixture(t)
	certificate, ready, err := state.BuildConsumerPartitionCertificate(local)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, state, certificate))
	broker := *state.brokers["node-1"]
	broker.IncarnationID = "new-process"
	broker.ConsumerRecoveryDefaultMinISR = 3
	data, err := json.Marshal(broker)
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Index: 3, Data: append([]byte("REGISTER:"), data...)}))
	require.Equal(t, 3, state.consumerEmptyISRMinISR)
	require.False(t, state.ConsumerPartitionCertificateCurrent())
	broker.IncarnationID = "another-process"
	broker.ConsumerRecoveryDefaultMinISR = 1
	data, err = json.Marshal(broker)
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Index: 4, Data: append([]byte("REGISTER:"), data...)}))
	require.Equal(t, 3, state.consumerEmptyISRMinISR)
}

func TestConsumerDistributedWarmWitnessRejectsMissingEvidence(t *testing.T) {
	directory := t.TempDir()
	fixture := consumerEmptyISRReplicaAt(t, directory, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy, []bool{true, false, true, false})
	state := fixture.state
	for _, id := range []string{"node-4", "node-5", "node-6"} {
		state.brokers[id] = &BrokerInfo{ID: id, Status: "active", RecoveryProtocol: RecoveryProtocolVersionCurrent, ConsumerRecoveryDefaultMinISR: 2, IncarnationID: id + "-process", IncarnationEpoch: 1}
	}
	for _, partition := range []int{1, 3} {
		meta := state.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(partition)]
		meta.Replicas, meta.Leader = []string{"node-4", "node-5", "node-6"}, "node-6"
		if len(meta.ISR) != 0 {
			meta.ISR = meta.Replicas
		}
	}
	proofs, err := state.BuildConsumerPartitionWitnesses(t.Context(), "node-1")
	require.NoError(t, err)
	require.Len(t, proofs, 1)
	require.True(t, state.ConsumerEmptyISRProofStillLocal(proofs[0]))
	defer state.consumerPartitionWitnesses[2].pin.Release()
	var files []string
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(path, ".history") {
			files = append(files, path)
		}
		return nil
	}))
	require.NotEmpty(t, files)
	require.NoError(t, os.Remove(files[0]))
	next, err := state.BuildConsumerPartitionWitnesses(t.Context(), "node-1")
	require.ErrorIs(t, err, disk.ErrConsumerHistoryProofUnavailable)
	require.Empty(t, next)
	require.False(t, state.ConsumerEmptyISRProofStillLocalFast(proofs[0]))
}

func TestConsumerRecoveryActivationRejectsChangedRegistration(t *testing.T) {
	state, _ := distributedConsumerFixture(t)
	state.consumerEmptyISRActivated = false
	state.consumerEmptyISRMinISR = 0
	activation, err := state.BuildConsumerEmptyISRActivation([]string{"node-1", "node-2", "node-3", "node-4", "node-5", "node-6"})
	require.NoError(t, err)
	broker := *state.brokers["node-1"]
	broker.LastSeen = time.Now()
	broker.ConsumerRecoveryDefaultMinISR = 3
	data, err := json.Marshal(broker)
	require.NoError(t, err)
	require.Nil(t, state.Apply(&raft.Log{Index: 2, Data: append([]byte("REGISTER:"), data...)}))
	data, err = json.Marshal(activation)
	require.NoError(t, err)
	require.ErrorContains(t, state.Apply(&raft.Log{Index: 3, Data: append([]byte("CONSUMER_EMPTY_ISR_ACTIVATE:"), data...)}).(error), "stale or missing")
	require.False(t, state.ConsumerEmptyISREnabled())
}

func TestCertifiedConsumerPartitionWitnessStopsRedundantEvidenceReads(t *testing.T) {
	directory := t.TempDir()
	fixture := consumerEmptyISRReplicaAt(t, directory, 0, []uint64{0, 0, 45, 155}, 0, consumerEmptyISRHealthy, []bool{true, false, true, false})
	state := fixture.state
	for _, id := range []string{"node-4", "node-5", "node-6"} {
		state.brokers[id] = &BrokerInfo{ID: id, Status: "active", RecoveryProtocol: RecoveryProtocolVersionCurrent, ConsumerRecoveryDefaultMinISR: 2, IncarnationID: id + "-process", IncarnationEpoch: 1}
	}
	for _, partition := range []int{1, 3} {
		meta := state.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(partition)]
		meta.Replicas, meta.Leader = []string{"node-4", "node-5", "node-6"}, "node-6"
		if len(meta.ISR) != 0 {
			meta.ISR = meta.Replicas
		}
	}
	local, err := state.BuildConsumerPartitionWitnesses(t.Context(), "node-1")
	require.NoError(t, err)
	require.Len(t, local, 1)
	require.True(t, state.ConsumerEmptyISRProofStillLocal(local[0]))
	defer state.consumerPartitionWitnesses[2].pin.Release()
	var proofs []ISRCatchupProof
	for p := 0; p < 4; p++ {
		m := state.partitionMetadata[consumerOffsets+"-"+strconv.Itoa(p)]
		members := m.Replicas[:2]
		if len(m.ISR) != 0 {
			members = []string{m.Leader}
		}
		for _, id := range members {
			b := state.brokers[id]
			proof := local[0]
			proof.Partition, proof.BrokerID, proof.IncarnationID, proof.IncarnationEpoch = p, id, b.IncarnationID, b.IncarnationEpoch
			proof.CommittedHWM, proof.LocalHWM, proof.LocalLEO = m.CommittedHWM, m.CommittedHWM, m.CommittedHWM
			proof.LeaderEpoch, proof.LifecycleEpoch = m.LeaderEpoch, m.LifecycleEpoch
			prefix, witness := *proof.RetainedPrefix, *proof.ConsumerHistory
			prefix.End = m.CommittedHWM
			if p != 2 {
				prefix.HistoryDigest = fmt.Sprintf("%064x", p+1)
				witness.HistoryVectorDigest = prefix.HistoryDigest
			}
			proof.RetainedPrefix, proof.ConsumerHistory = &prefix, &witness
			proofs = append(proofs, proof)
		}
	}
	certificate, ready, err := state.BuildConsumerPartitionCertificate(proofs)
	require.NoError(t, err)
	require.True(t, ready)
	require.Nil(t, applyDistributedCertificate(t, state, certificate))
	before := fixture.work()
	for i := 0; i < 3; i++ {
		refreshed, err := state.BuildConsumerPartitionWitnesses(t.Context(), "node-1")
		require.NoError(t, err)
		require.Empty(t, refreshed, "the certified local witness need not be republished")
	}
	require.Equal(t, before.HistoryEvidenceBytes, fixture.work().HistoryEvidenceBytes)
	require.Equal(t, before.DecodedFrames, fixture.work().DecodedFrames)
	// The saved source witness still authorizes a transfer, but an actual
	// checked publication must reject damaged companion evidence.
	request := BootstrapBeginRequest{RecoveryAuthority: certificate.Authority, Partition: 2, FixedEnd: local[0].CommittedHWM,
		Source: BootstrapProcessIdentity{BrokerID: local[0].BrokerID, IncarnationID: local[0].IncarnationID, IncarnationEpoch: local[0].IncarnationEpoch}}
	_, ok := state.consumerPartitionSourceGeneration(request)
	require.True(t, ok)
	var files []string
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(path, ".history") {
			files = append(files, path)
		}
		return nil
	}))
	require.NotEmpty(t, files)
	require.NoError(t, os.Remove(files[0]))
	require.False(t, state.ConsumerEmptyISRProofStillLocal(local[0]))
	require.False(t, state.ConsumerEmptyISRProofStillLocalFast(local[0]))
	_, ok = state.consumerPartitionSourceGeneration(request)
	require.False(t, ok)
}
