package coordinator

import (
	"errors"
	"strings"
)

var errConsumerHistoryOffsetOrder = errors.New("consumer history requires sorted offset replay")

type historyOffsetChainKey struct {
	group, topic string
	epoch        uint64
}

type historyOffsetChain struct {
	first, last ConsumerMetadataRecord
}

type historyOffsetChains map[historyOffsetChainKey]historyOffsetChain

// Adjacent complete snapshots with increasing revisions and nondecreasing
// offsets imply the same property for every subsequence. Retain the first and
// last (which also bound the set of partitions and inferred activity). A
// historical ordering anomaly or an initial-offset registration falls back
// to the existing full replay, including its exact conflict handling.
func (chains historyOffsetChains) observe(record ConsumerMetadataRecord, status *ConsumerMetadataRecoveryStatus) error {
	if strings.ContainsRune(record.Group, '\x00') || strings.ContainsRune(record.Topic, '\x00') {
		return errConsumerHistoryOffsetOrder
	}
	key := historyOffsetChainKey{record.Group, record.Topic, record.Epoch}
	chain, exists := chains[key]
	status.OffsetRecords++
	if !exists {
		chains[key] = historyOffsetChain{record, record}
		return nil
	}
	if record.Revision < chain.last.Revision || record.Timestamp.Before(chain.last.Timestamp) {
		return errConsumerHistoryOffsetOrder
	}
	if record.Revision == chain.last.Revision {
		if !sameConsumerMetadataRecord(record, chain.last) {
			return errConsumerHistoryOffsetOrder
		}
		status.OrphanRecords++
		return nil
	}
	i := 0
	for _, old := range chain.last.Offsets {
		for i < len(record.Offsets) && record.Offsets[i].Partition < old.Partition {
			i++
		}
		if i == len(record.Offsets) || record.Offsets[i].Partition != old.Partition || record.Offsets[i].Offset < old.Offset {
			return errConsumerHistoryOffsetOrder
		}
	}
	chain.last = record
	chains[key] = chain
	return nil
}

func (chains historyOffsetChains) materialize(candidates *consumerMetadataCandidates) {
	for _, chain := range chains {
		candidates.offsetSnapshots[offsetCandidateIdentity(chain.first)] = offsetCandidate{record: chain.first}
		candidates.offsetSnapshots[offsetCandidateIdentity(chain.last)] = offsetCandidate{record: chain.last}
	}
}
