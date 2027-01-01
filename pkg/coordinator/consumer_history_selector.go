package coordinator

import "github.com/cursus-io/cursus/pkg/types"

// A compaction selector consumes the already validated record from the
// committed scan. It retains only the latest value for each physical key.
type historySelectedRecord struct {
	Message types.Message
	record  ConsumerMetadataRecord
}
type historyRecordSelector struct {
	selected map[replayIndexKey]historySelectedRecord
	epochs   map[string]uint64
}

func (s *historyRecordSelector) observe(message types.Message, record ConsumerMetadataRecord) (historySelectedRecord, bool) {
	if record.Epoch > s.epochs[record.Group] {
		s.epochs[record.Group] = record.Epoch
	}
	key := replayIndexRecordKey(record)
	previous, exists := s.selected[key]
	current := historySelectedRecord{message, record}
	if exists {
		old := previous.record
		if record.Epoch < old.Epoch || record.Epoch == old.Epoch && record.Revision < old.Revision {
			return current, true
		}
		if record.Epoch == old.Epoch && record.Revision == old.Revision {
			if record.Type != ConsumerMetadataRecordLifecycleSnapshot || sameConsumerMetadataRecord(record, old) || (!sameEmptyLifecycleState(record, old) && previous.Message.Offset >= message.Offset) {
				return current, true
			}
		}
	}
	s.selected[key] = current
	return previous, exists
}
