package types

import (
	"crypto/sha256"
	"encoding/json"
)

// ConsumerHistoryRemoval binds a certified removal to the exact original frame
// without retaining its key or payload for the lifetime of the certificate.
type ConsumerHistoryRemoval struct {
	Offset            uint64
	Digest            [sha256.Size]byte
	TransactionalID   string
	Epoch             int64
	TransactionMarker string
}

// ConsumerHistoryDigest matches the broker's retained message representation.
// Topic and partition are bound by the storage witness rather than the frame.
func ConsumerHistoryDigest(message Message) ([sha256.Size]byte, error) {
	message.Topic, message.Partition = "", 0
	encoded, err := json.Marshal(message)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

func NewConsumerHistoryRemoval(message Message) (ConsumerHistoryRemoval, error) {
	digest, err := ConsumerHistoryDigest(message)
	if err != nil {
		return ConsumerHistoryRemoval{}, err
	}
	return ConsumerHistoryRemoval{
		Offset: message.Offset, Digest: digest, TransactionalID: message.TransactionalID,
		Epoch: message.Epoch, TransactionMarker: message.TransactionMarker,
	}, nil
}
