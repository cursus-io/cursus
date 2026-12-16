package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConsumerHistoryDigestPreservesOriginalBytes(t *testing.T) {
	first := Message{Offset: 7, EventID: string([]byte{0xfe}), ControlBatchKey: nil}
	second := first
	second.EventID = string([]byte{0xff})
	firstDigest, err := ConsumerHistoryDigest(first)
	require.NoError(t, err)
	secondDigest, err := ConsumerHistoryDigest(second)
	require.NoError(t, err)
	require.NotEqual(t, firstDigest, secondDigest, "invalid UTF-8 bytes must remain distinct")

	second = first
	second.ControlBatchKey = []byte{}
	secondDigest, err = ConsumerHistoryDigest(second)
	require.NoError(t, err)
	require.NotEqual(t, firstDigest, secondDigest, "nil and empty byte slices differ in the original frame")

	second = first
	second.Topic, second.Partition = "physical-topic", 2
	secondDigest, err = ConsumerHistoryDigest(second)
	require.NoError(t, err)
	require.Equal(t, firstDigest, secondDigest, "the storage witness binds transport topic and partition")
}
