package fsm

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

func TestBrokerFailureDomainRegistrationAndLegacySnapshot(t *testing.T) {
	f := NewBrokerFSM(nil, nil)
	require.Nil(t, f.applyRegisterCommand(`{"id":"legacy","addr":"legacy:9001","status":"active"}`))
	require.Nil(t, f.applyRegisterCommand(`{"id":"broker","addr":"broker:9001","status":"active","incarnation_id":"current","failure_domain":"region-az.1"}`))
	require.Error(t, f.applyRegisterCommand(`{"id":"broker","addr":"broker:9001","status":"active","failure_domain":"az 2"}`).(error))
	require.Equal(t, "region-az.1", f.GetBroker("broker").FailureDomain)
	snapshot, err := f.Snapshot()
	require.NoError(t, err)
	defer snapshot.Release()
	sink := &failureDomainSnapshotSink{}
	require.NoError(t, snapshot.Persist(sink))
	require.NotContains(t, sink.String(), "failure_domain")

	restored := NewBrokerFSM(nil, nil)
	require.NoError(t, restored.Restore(io.NopCloser(strings.NewReader(sink.String()))))
	require.Empty(t, restored.GetBroker("legacy").FailureDomain)
	require.Empty(t, restored.GetBroker("broker").FailureDomain)
	encoded, err := json.Marshal(restored.GetBroker("legacy"))
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "failure_domain")

	stale := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"retired","failure_domain":"wrong-rack"}`)}
	require.NotNil(t, restored.Apply(stale))
	require.Empty(t, restored.GetBroker("broker").FailureDomain)
	report := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"current","failure_domain":"region-az.1"}`)}
	require.Nil(t, f.Apply(report))
	require.Nil(t, restored.Apply(report))
	require.Equal(t, f.GetBroker("broker"), restored.GetBroker("broker"))
	conflict := &raft.Log{Data: []byte(`BROKER_FAILURE_DOMAIN:{"broker_id":"broker","incarnation_id":"current","failure_domain":"wrong-rack"}`)}
	require.NotNil(t, restored.Apply(conflict))
	require.Equal(t, "region-az.1", restored.GetBroker("broker").FailureDomain)

	require.Nil(t, restored.applyDeregisterCommand(`{"id":"broker","incarnation_id":"current","incarnation_epoch":1}`))
	require.NotNil(t, restored.Apply(report))
	require.Equal(t, "inactive", restored.GetBroker("broker").Status)
}

type failureDomainSnapshotSink struct {
	bytes.Buffer
}

func (*failureDomainSnapshotSink) ID() string    { return "failure-domain" }
func (*failureDomainSnapshotSink) Cancel() error { return nil }
func (*failureDomainSnapshotSink) Close() error  { return nil }
