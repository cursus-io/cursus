package types

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"reflect"
	"strconv"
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
	h := sha256.New()
	_, _ = h.Write([]byte("cursus-consumer-history-removal-v1"))
	value := reflect.ValueOf(message)
	typeOfMessage := value.Type()
	for i := 0; i < value.NumField(); i++ {
		field := value.Field(i)
		writeConsumerHistoryBytes(h, []byte(typeOfMessage.Field(i).Name))
		writeConsumerHistoryBytes(h, []byte(field.Kind().String()))
		switch field.Kind() {
		case reflect.String:
			writeConsumerHistoryBytes(h, []byte(field.String()))
		case reflect.Bool:
			if field.Bool() {
				writeConsumerHistoryUint(h, 1)
			} else {
				writeConsumerHistoryUint(h, 0)
			}
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			writeConsumerHistoryBytes(h, []byte(strconv.FormatInt(field.Int(), 10)))
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			writeConsumerHistoryUint(h, field.Uint())
		case reflect.Slice:
			if field.Type().Elem().Kind() != reflect.Uint8 {
				return [sha256.Size]byte{}, fmt.Errorf("unsupported consumer history field %s: %s", typeOfMessage.Field(i).Name, field.Type())
			}
			if field.IsNil() {
				writeConsumerHistoryUint(h, 0)
			} else {
				writeConsumerHistoryUint(h, 1)
				writeConsumerHistoryBytes(h, field.Bytes())
			}
		default:
			return [sha256.Size]byte{}, fmt.Errorf("unsupported consumer history field %s: %s", typeOfMessage.Field(i).Name, field.Type())
		}
	}
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func writeConsumerHistoryUint(h hash.Hash, value uint64) {
	var bytes [8]byte
	binary.BigEndian.PutUint64(bytes[:], value)
	_, _ = h.Write(bytes[:])
}

func writeConsumerHistoryBytes(h hash.Hash, value []byte) {
	writeConsumerHistoryUint(h, uint64(len(value)))
	_, _ = h.Write(value)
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
