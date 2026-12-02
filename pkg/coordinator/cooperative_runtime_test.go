package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/stretchr/testify/require"
)

func runtimeCooperativeFixture(t *testing.T, count int) (*Coordinator, []CooperativePartition, *[]ConsumerMetadataRecord) {
	t.Helper()
	c, err := NewCoordinatorWithRecovery(context.Background(), config.DefaultConfig(), &metadataReplayHandler{})
	require.NoError(t, err)
	t.Cleanup(c.Stop)
	records := new([]ConsumerMetadataRecord)
	c.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error { *records = append(*records, record); return nil })
	require.NoError(t, c.RegisterGroup("orders", "workers", count))
	parts := make([]CooperativePartition, count)
	for i := range parts {
		parts[i] = CooperativePartition{Topic: "orders", Partition: i, LifecycleEpoch: 1}
	}
	return c, parts, records
}

func runtimeJoin(t *testing.T, c *Coordinator, parts []CooperativePartition, member string) CooperativeMembership {
	t.Helper()
	m, err := c.ReconcileCooperative("workers", member, 0, 0, parts, nil, false)
	require.NoError(t, err)
	return m
}
func runtimeHeartbeat(t *testing.T, c *Coordinator, parts []CooperativePartition, m CooperativeMembership, acks []CooperativeRevocation) CooperativeMembership {
	t.Helper()
	result, err := c.ReconcileCooperative("workers", m.Member, m.RegistrationEpoch, m.Session, parts, acks, false)
	require.NoError(t, err)
	return result
}
func membershipAcks(m CooperativeMembership) []CooperativeRevocation {
	var result []CooperativeRevocation
	for _, g := range m.Grants {
		if g.RevokeRevision > 0 {
			result = append(result, CooperativeRevocation{Partition: g.Partition, GrantEpoch: g.Epoch, RevokeRevision: g.RevokeRevision})
		}
	}
	return result
}

func TestCooperativeRuntimeHandoffRecoveryAndRecoveryWork(t *testing.T) {
	c, parts, records := runtimeCooperativeFixture(t, 120)
	a := runtimeJoin(t, c, parts, "a")
	b := runtimeJoin(t, c, parts, "b")
	require.Empty(t, b.Grants)
	a = runtimeHeartbeat(t, c, parts, a, nil)
	acks := membershipAcks(a)
	require.Len(t, acks, 60)
	writes := len(*records)
	for range 20 {
		runtimeHeartbeat(t, c, parts, a, nil)
	}
	require.Len(t, *records, writes, "unchanged heartbeats do not rewrite ownership")
	old := a.Grants[len(a.Grants)-1]
	require.NoError(t, c.CommitCooperative("workers", a.RegistrationEpoch, old, 10), "old owner may finish before ACK")
	var messages []types.Message
	bytes := 0
	for i, record := range *records {
		message := encodedMetadataMessage(t, record, uint64(i))
		bytes += len(message.Payload)
		messages = append(messages, message)
	}
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	recovered, err := NewCoordinatorWithRecovery(context.Background(), cfg, &metadataReplayHandler{messages: map[int][]types.Message{0: messages}})
	require.NoError(t, err)
	t.Cleanup(recovered.Stop)
	recovered.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error { return nil })
	before := c.ExportState()["workers"].Cooperative
	require.Equal(t, before, recovered.ExportState()["workers"].Cooperative)
	a = runtimeHeartbeat(t, recovered, parts, a, acks)
	b = runtimeHeartbeat(t, recovered, parts, b, nil)
	require.Len(t, a.Grants, 60)
	require.Len(t, b.Grants, 60)
	require.ErrorContains(t, recovered.CommitCooperative("workers", a.RegistrationEpoch, old, 11), "cooperative_fenced")
	require.ErrorContains(t, recovered.ValidateCooperativeRead("workers", a.RegistrationEpoch, &old), "cooperative_fenced")
	runtimeHeartbeat(t, recovered, parts, a, acks)
	require.Len(t, recovered.ExportState()["workers"].Cooperative.Current, 120)
	snapshot, err := json.Marshal(recovered.ExportState())
	require.NoError(t, err)
	t.Logf("replay_records=%d replay_payload_bytes=%d decoded_grants=%d snapshot_bytes=%d moved_partitions=60 retained_partitions=60", len(messages), bytes, 240, len(snapshot))
}

func TestCooperativeRuntimeFailedWriteDoesNotPublish(t *testing.T) {
	c, parts, _ := runtimeCooperativeFixture(t, 4)
	a := runtimeJoin(t, c, parts, "a")
	before := c.ExportState()["workers"].Cooperative
	c.SetOffsetRecordWriter(func(ConsumerMetadataRecord) error { return errors.New("append unavailable") })
	_, err := c.ReconcileCooperative("workers", "b", 0, 0, parts, nil, false)
	require.ErrorContains(t, err, "append unavailable")
	require.Equal(t, before, c.ExportState()["workers"].Cooperative)
	require.ErrorContains(t, c.ValidateCooperativeRead("workers", a.RegistrationEpoch, &a.Grants[0]), "coordinator_not_available")
	_, err = c.ReconcileCooperative("workers", "c", 0, 0, parts, nil, false)
	require.Error(t, err, "ambiguous append blocks revision reuse until recovery")
}

func TestCooperativeRuntimeExpirationAndLifecycleFence(t *testing.T) {
	c, parts, _ := runtimeCooperativeFixture(t, 4)
	a := runtimeJoin(t, c, parts, "a")
	b := runtimeJoin(t, c, parts, "b")
	c.mu.Lock()
	c.groups["workers"].Members["a"].LastHeartbeat = time.Now().Add(-time.Hour)
	c.mu.Unlock()
	require.NoError(t, c.expireCooperative("workers", time.Minute))
	b = runtimeHeartbeat(t, c, parts, b, nil)
	require.Len(t, b.Grants, 4)
	_, err := c.ReconcileCooperative("workers", "a", a.RegistrationEpoch, a.Session, parts, nil, false)
	require.ErrorContains(t, err, "cooperative_fenced")
	before := b.Grants[0]
	for i := range parts {
		parts[i].LifecycleEpoch++
	}
	b = runtimeHeartbeat(t, c, parts, b, nil)
	require.Len(t, b.Grants, 4)
	require.ErrorContains(t, c.ValidateCooperativeRead("workers", b.RegistrationEpoch, &before), "cooperative_fenced")
	a = runtimeJoin(t, c, parts, "a")
	require.Greater(t, a.Session, before.Session)
}

func TestCooperativeRuntimeTransactionBarrier(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprint(commit), func(t *testing.T) {
			c, parts, _ := runtimeCooperativeFixture(t, 2)
			a := runtimeJoin(t, c, parts, "a")
			grant := a.Grants[1]
			reservation := TransactionOffsetReservation{TransactionalID: "tx", ProducerID: "p", ProducerEpoch: 1, MemberID: "a", Generation: 0, Offsets: []ReservedTransactionOffset{{Topic: "orders", Partition: 1, Offset: 7}}, Grants: []CooperativeGrant{grant}}
			require.NoError(t, c.PrepareOffsetReservation("workers", a.RegistrationEpoch, reservation))
			b := runtimeJoin(t, c, parts, "b")
			a = runtimeHeartbeat(t, c, parts, a, nil)
			a = runtimeHeartbeat(t, c, parts, a, membershipAcks(a))
			b = runtimeHeartbeat(t, c, parts, b, nil)
			require.Empty(t, b.Grants, "reservation blocks transfer after quiescence")
			require.NoError(t, c.PrepareOffsetReservation("workers", a.RegistrationEpoch, reservation), "durable retry remains valid after revocation")
			require.NoError(t, c.ResolveOffsetReservation("workers", a.RegistrationEpoch, "tx", "p", 1, commit))
			b = runtimeHeartbeat(t, c, parts, b, nil)
			require.Len(t, b.Grants, 1)
			value, found := c.GetOffset("workers", "orders", 1)
			if commit {
				require.True(t, found)
				require.Equal(t, uint64(7), value)
			} else {
				require.False(t, found)
			}
			reservation.TransactionalID = "stale"
			require.ErrorContains(t, c.PrepareOffsetReservation("workers", a.RegistrationEpoch, reservation), "cooperative_fenced")
		})
	}
}

func TestCooperativeRuntimeRetainedGrantDuringDurableHandoff(t *testing.T) {
	c, parts, _ := runtimeCooperativeFixture(t, 4)
	a := runtimeJoin(t, c, parts, "a")
	runtimeJoin(t, c, parts, "b")
	a = runtimeHeartbeat(t, c, parts, a, nil)
	retained, moving := a.Grants[0], a.Grants[3]
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(resume) })
	c.SetOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
		if record.Type == ConsumerMetadataRecordLifecycleSnapshot {
			close(entered)
			<-resume
		}
		return nil
	})
	done := make(chan error, 1)
	go func() {
		_, err := c.ReconcileCooperative("workers", a.Member, a.RegistrationEpoch, a.Session, parts, membershipAcks(a), false)
		done <- err
	}()
	<-entered
	require.NoError(t, c.ValidateCooperativeRead("workers", a.RegistrationEpoch, &retained))
	require.NoError(t, c.CommitCooperative("workers", a.RegistrationEpoch, retained, 5))
	require.ErrorContains(t, c.ValidateCooperativeRead("workers", a.RegistrationEpoch, &moving), "coordinator_not_available")
	require.ErrorContains(t, c.CommitCooperative("workers", a.RegistrationEpoch, moving, 5), "coordinator_not_available")
	once.Do(func() { close(resume) })
	require.NoError(t, <-done)
	require.ErrorContains(t, c.ValidateCooperativeRead("workers", a.RegistrationEpoch, &moving), "cooperative_fenced")
	offset, found := c.GetOffset("workers", "orders", 0)
	require.True(t, found)
	require.Equal(t, uint64(5), offset)
}

func TestCooperativeRuntimeRejectsNegativeLegacyGeneration(t *testing.T) {
	c, parts, records := runtimeCooperativeFixture(t, 1)
	c.mu.Lock()
	c.groups["workers"].Generation = -1
	c.mu.Unlock()
	writes := len(*records)
	_, err := c.ReconcileCooperative("workers", "a", 0, 0, parts, nil, false)
	require.ErrorContains(t, err, "invalid_generation")
	require.Nil(t, c.ExportGroupState("workers").Cooperative)
	require.Len(t, *records, writes)
}

func TestCooperativeRuntimeStrictRecoveryClearsAmbiguousLifecycleFence(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		t.Run(fmt.Sprint(persisted), func(t *testing.T) {
			c := newAuthorityTestCoordinator(t)
			reader := strictReader(c)
			fail := false
			c.SetRoutedOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
				c.RecordConsumerMetadataSource(record.Group, 0)
				if !fail || persisted {
					reader.messages[0] = append(reader.messages[0], encodedMetadataMessage(t, record, uint64(len(reader.messages[0]))))
				}
				if fail {
					return errors.New("ambiguous append")
				}
				return nil
			})
			require.NoError(t, c.RegisterGroup("orders", "workers", 2))
			parts := []CooperativePartition{{Topic: "orders", Partition: 0, LifecycleEpoch: 1}, {Topic: "orders", Partition: 1, LifecycleEpoch: 1}}
			a := runtimeJoin(t, c, parts, "a")
			fail = true
			_, err := c.ReconcileCooperative("workers", "b", 0, 0, parts, nil, false)
			require.ErrorContains(t, err, "ambiguous append")
			require.True(t, c.lifecyclePending["workers"])
			release := acquireReplay(t, c)
			reader.read = func(int, uint64, int) ([]types.Message, error) { return nil, errors.New("log unavailable") }
			_, err = c.PrepareFullConsumerMetadataReplay(reader)
			require.Error(t, err)
			require.True(t, c.lifecyclePending["workers"], "failed recovery must remain fenced")
			reader.read = nil
			prepared, err := c.PrepareFullConsumerMetadataReplay(reader)
			require.NoError(t, err)
			require.NoError(t, c.ApplyFullConsumerMetadataReplayAndComplete(prepared))
			release()
			require.False(t, c.lifecyclePending["workers"])
			fail = false
			a = runtimeHeartbeat(t, c, parts, a, nil)
			require.NoError(t, c.CommitCooperative("workers", a.RegistrationEpoch, a.Grants[0], 1))
			runtimeJoin(t, c, parts, "b")
		})
	}
}

func TestCooperativeRuntimeGrowsWithPendingTransaction(t *testing.T) {
	c, original, _ := runtimeCooperativeFixture(t, 1)
	a := runtimeJoin(t, c, original, "a")
	b := runtimeJoin(t, c, original, "b")
	require.Empty(t, b.Grants)
	retained := a.Grants[0]
	require.NoError(t, c.CommitCooperative("workers", a.RegistrationEpoch, retained, 5))
	reservation := TransactionOffsetReservation{
		TransactionalID: "saga", ProducerID: "producer", ProducerEpoch: 1, MemberID: a.Member,
		Offsets: []ReservedTransactionOffset{{Topic: "orders", Partition: 0, Offset: 6}},
		Grants:  []CooperativeGrant{retained},
	}
	require.NoError(t, c.PrepareOffsetReservation("workers", a.RegistrationEpoch, reservation))

	grown := []CooperativePartition{
		original[0],
		{Topic: "orders", Partition: 1, LifecycleEpoch: 1},
		{Topic: "orders", Partition: 2, LifecycleEpoch: 1},
		{Topic: "orders", Partition: 3, LifecycleEpoch: 1},
	}
	a = runtimeHeartbeat(t, c, grown, a, nil)
	b = runtimeHeartbeat(t, c, grown, b, nil)
	require.Len(t, a.Grants, 2)
	require.Len(t, b.Grants, 2)
	require.Contains(t, a.Grants, retained)
	group := c.ExportGroupState("workers")
	require.Equal(t, []int{0, 1, 2, 3}, group.Partitions)
	require.Equal(t, a.RegistrationEpoch, group.RegistrationEpoch)
	require.Len(t, group.OffsetReservations, 1)

	_, err := c.ReconcileCooperative("workers", a.Member, a.RegistrationEpoch, a.Session, original, nil, false)
	require.ErrorContains(t, err, "stale_cooperative_topology")
	require.Equal(t, group.Cooperative, c.ExportGroupState("workers").Cooperative)
	require.NoError(t, c.ResolveOffsetReservation("workers", a.RegistrationEpoch, "saga", "producer", 1, true))
	require.EqualValues(t, 6, mustOffset(t, c, "workers", "orders", 0))
	require.NoError(t, c.CommitCooperative("workers", a.RegistrationEpoch, retained, 7))
}

func TestCooperativeRuntimeRecoversAmbiguousPartitionGrowth(t *testing.T) {
	for _, published := range []bool{false, true} {
		t.Run(fmt.Sprint(published), func(t *testing.T) {
			c := newAuthorityTestCoordinator(t)
			reader := strictReader(c)
			loseAck := false
			c.SetRoutedOffsetRecordWriter(func(record ConsumerMetadataRecord) error {
				c.RecordConsumerMetadataSource(record.Group, 0)
				if !loseAck || published {
					reader.messages[0] = append(reader.messages[0], encodedMetadataMessage(t, record, uint64(len(reader.messages[0]))))
				}
				if loseAck {
					return errors.New("append acknowledgement lost")
				}
				return nil
			})
			require.NoError(t, c.RegisterGroup("orders", "workers", 1))
			parts := []CooperativePartition{{Topic: "orders", Partition: 0, LifecycleEpoch: 1}}
			member := runtimeJoin(t, c, parts, "a")
			retained := member.Grants[0]
			require.NoError(t, c.CommitCooperative("workers", member.RegistrationEpoch, retained, 9))
			parts = append(parts, CooperativePartition{Topic: "orders", Partition: 1, LifecycleEpoch: 1})
			loseAck = true
			_, err := c.ReconcileCooperative("workers", member.Member, member.RegistrationEpoch, member.Session, parts, nil, false)
			require.ErrorContains(t, err, "append acknowledgement lost")
			require.Equal(t, []int{0}, c.ExportGroupState("workers").Partitions)
			require.ErrorIs(t, c.CommitCooperative("workers", member.RegistrationEpoch, retained, 10), ErrConsumerMetadataRecovering)

			release := acquireReplay(t, c)
			t.Cleanup(release)
			prepared, err := c.PrepareFullConsumerMetadataReplay(reader)
			require.NoError(t, err)
			require.NoError(t, c.ApplyFullConsumerMetadataReplayAndComplete(prepared))
			release()
			require.EqualValues(t, 9, mustOffset(t, c, "workers", "orders", 0))
			writes := len(reader.messages[0])
			loseAck = false
			member = runtimeHeartbeat(t, c, parts, member, nil)
			require.Len(t, member.Grants, 2)
			require.Contains(t, member.Grants, retained)
			require.Equal(t, []int{0, 1}, c.ExportGroupState("workers").Partitions)
			if published {
				require.Len(t, reader.messages[0], writes, "retry must reuse the recovered growth")
			} else {
				require.Len(t, reader.messages[0], writes+1, "retry must finish an unpublished growth")
			}
		})
	}
}

func TestCooperativeSubscriptionDuringRecovery(t *testing.T) {
	c := newAuthorityTestCoordinator(t)
	require.NoError(t, c.RegisterGroup("orders", "workers", 2))
	_, err := c.CooperativeSubscription("missing", "orders")
	require.ErrorContains(t, err, "group_not_found")
	_, err = c.CooperativeSubscription("workers", "other")
	require.ErrorContains(t, err, "invalid_cooperative_payload")
	release := acquireReplay(t, c)
	_, err = c.CooperativeSubscription("workers", "orders")
	require.ErrorIs(t, err, ErrConsumerMetadataRecovering)
	release()
	count, err := c.CooperativeSubscription("workers", "orders")
	require.NoError(t, err)
	require.Equal(t, 2, count)
}

func TestCooperativeRecoveryRejectsInvalidGrowth(t *testing.T) {
	group := &GroupMetadata{TopicName: "orders", Partitions: []int{0, 1}}
	for _, tc := range []struct {
		name        string
		parts       []int
		cooperative bool
	}{
		{"missing intermediate partition", []int{0, 1, 3}, true},
		{"shrunk partition set", []int{0}, true},
		{"growth without cooperative ownership", []int{0, 1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := &GroupLifecycleSnapshot{Partitions: tc.parts}
			if tc.cooperative {
				snapshot.Cooperative = &CooperativeAssignment{}
			}
			require.False(t, matchesRegisteredPartitions(group, snapshot))
		})
	}
}
