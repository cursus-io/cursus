package coordinator

import (
	"fmt"
	"reflect"
	"sort"
	"time"
)

// ReservedTransactionOffset binds a next offset to the input partition whose
// committed position must remain stable until the transaction is resolved.
type ReservedTransactionOffset struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    uint64 `json:"offset"`
}

// TransactionOffsetReservation is the durable authorization granted by the
// group coordinator before the transaction coordinator prepares a commit.
// Group registration epoch and snapshot revision live on the enclosing record.
// Membership may subsequently change without invalidating this authorization.
type TransactionOffsetReservation struct {
	Grants          []CooperativeGrant          `json:"grants,omitempty"`
	TransactionalID string                      `json:"transactional_id"`
	ProducerID      string                      `json:"producer_id"`
	ProducerEpoch   int64                       `json:"producer_epoch"`
	MemberID        string                      `json:"member_id"`
	Generation      int                         `json:"generation"`
	Offsets         []ReservedTransactionOffset `json:"offsets"`
}

// OffsetReservationDecision retains the highest resolved producer epoch for a
// transactional ID. Releasing an input fence must also fence delayed prepare
// requests; an empty reservation snapshot alone cannot do that.
type OffsetReservationDecision struct {
	ProducerID    string `json:"producer_id"`
	ProducerEpoch int64  `json:"producer_epoch"`
	Committed     bool   `json:"committed"`
}

func cloneReservationDecisions(decisions map[string]OffsetReservationDecision) map[string]OffsetReservationDecision {
	if len(decisions) == 0 {
		return nil
	}
	result := make(map[string]OffsetReservationDecision, len(decisions))
	for id, decision := range decisions {
		result[id] = decision
	}
	return result
}

func validateReservationDecisions(decisions map[string]OffsetReservationDecision) error {
	for id, decision := range decisions {
		if id == "" || decision.ProducerID == "" || decision.ProducerEpoch < 0 {
			return fmt.Errorf("invalid offset reservation decision")
		}
	}
	return nil
}

func cloneOffsetReservations(reservations []TransactionOffsetReservation) []TransactionOffsetReservation {
	if len(reservations) == 0 {
		return nil
	}
	result := append([]TransactionOffsetReservation(nil), reservations...)
	for i := range result {
		result[i].Grants = append([]CooperativeGrant(nil), result[i].Grants...)
		sort.Slice(result[i].Grants, func(a, b int) bool {
			l, r := result[i].Grants[a].Partition, result[i].Grants[b].Partition
			if l.Topic != r.Topic {
				return l.Topic < r.Topic
			}
			return l.Partition < r.Partition
		})
		result[i].Offsets = append([]ReservedTransactionOffset(nil), result[i].Offsets...)
		sort.Slice(result[i].Offsets, func(a, b int) bool {
			left, right := result[i].Offsets[a], result[i].Offsets[b]
			if left.Topic != right.Topic {
				return left.Topic < right.Topic
			}
			return left.Partition < right.Partition
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].TransactionalID < result[j].TransactionalID })
	return result
}

func validateOffsetReservations(reservations []TransactionOffsetReservation) error {
	transactions := make(map[string]bool, len(reservations))
	partitions := make(map[TopicPartition]bool)
	for _, reservation := range reservations {
		if reservation.TransactionalID == "" || reservation.ProducerID == "" || reservation.ProducerEpoch < 0 || reservation.MemberID == "" || reservation.Generation < 0 || len(reservation.Offsets) == 0 {
			return fmt.Errorf("invalid transaction offset reservation identity or offsets")
		}
		if transactions[reservation.TransactionalID] {
			return fmt.Errorf("duplicate transaction offset reservation %q", reservation.TransactionalID)
		}
		transactions[reservation.TransactionalID] = true
		if len(reservation.Grants) > 0 {
			if len(reservation.Grants) != len(reservation.Offsets) {
				return fmt.Errorf("reservation ownership count mismatch")
			}
			grants := make(map[TopicPartition]bool, len(reservation.Grants))
			var session uint64
			for _, grant := range reservation.Grants {
				key := TopicPartition{Topic: grant.Partition.Topic, Partition: grant.Partition.Partition}
				if !validCooperativePartition(grant.Partition) || grant.Member != reservation.MemberID || grant.Session == 0 || grant.Epoch == 0 || grants[key] || (session != 0 && grant.Session != session) {
					return fmt.Errorf("invalid reservation ownership")
				}
				session = grant.Session
				grants[key] = true
			}
			for _, offset := range reservation.Offsets {
				if !grants[TopicPartition{Topic: offset.Topic, Partition: offset.Partition}] {
					return fmt.Errorf("reservation ownership partition mismatch")
				}
			}
		}

		for _, offset := range reservation.Offsets {
			if offset.Topic == "" || offset.Partition < 0 {
				return fmt.Errorf("invalid reserved offset partition")
			}
			partition := TopicPartition{Topic: offset.Topic, Partition: offset.Partition}
			if partitions[partition] {
				return fmt.Errorf("overlapping transaction offset reservations topic=%s partition=%d", offset.Topic, offset.Partition)
			}
			partitions[partition] = true
		}
	}
	return nil
}

func restoreOffsetReservations(groups map[string]*GroupMetadata, snapshots map[string]lifecycleSnapshotCandidate) (int, error) {
	orphans := 0
	for name, candidate := range snapshots {
		record := candidate.record
		group := groups[name]
		if group == nil || group.RegistrationEpoch != record.Epoch {
			orphans++
			continue
		}
		if err := validateOffsetReservations(record.Reservations); err != nil {
			return orphans, err
		}
		for _, reservation := range record.Reservations {
			for _, offset := range reservation.Offsets {
				if !groupAcceptsTopic(group, offset.Topic) || offset.Partition >= groupTopicPartitionCount(group, offset.Topic) {
					return orphans, fmt.Errorf("reservation references undeclared group partition group=%s topic=%s partition=%d", name, offset.Topic, offset.Partition)
				}
			}
		}
		group.OffsetReservations = cloneOffsetReservations(record.Reservations)
		group.ReservationDecisions = cloneReservationDecisions(record.ReservationDecisions)
		group.ReservationRevision = record.Revision
	}
	return orphans, nil
}

// PrepareOffsetReservation persists authorization while membership and offset
// mutations are excluded. The controller must receive success before persisting
// prepare_commit. An identical retry remains valid after membership changes.
func (c *Coordinator) PrepareOffsetReservation(groupName string, registrationEpoch uint64, reservation TransactionOffsetReservation) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	if err := validateOffsetReservations([]TransactionOffsetReservation{reservation}); err != nil {
		return err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	group := c.groups[groupName]
	if group == nil {
		return fmt.Errorf("group %q not found", groupName)
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if registrationEpoch == 0 || group.RegistrationEpoch != registrationEpoch {
		return fmt.Errorf("ERROR: group_epoch_mismatch group=%s", groupName)
	}
	if group.Cooperative == nil && len(reservation.Grants) > 0 {
		return fmt.Errorf("ERROR: cooperative_fenced")
	}
	if c.lifecyclePending[groupName] {
		return fmt.Errorf("group %q lifecycle update in progress", groupName)
	}
	reservation = cloneOffsetReservations([]TransactionOffsetReservation{reservation})[0]
	if decision, ok := group.ReservationDecisions[reservation.TransactionalID]; ok {
		if reservation.ProducerEpoch <= decision.ProducerEpoch {
			return fmt.Errorf("transaction offset reservation already resolved or producer fenced")
		}
	}
	for _, existing := range group.OffsetReservations {
		if existing.TransactionalID == reservation.TransactionalID {
			if reflect.DeepEqual(existing, reservation) {
				// A previous append may have failed after reaching disk. Keep
				// the input fenced and confirm a new checkpoint before ACKing.
				return c.persistOffsetReservationsLocked(groupName, group, group.OffsetReservations)
			}
			return fmt.Errorf("transaction offset reservation conflict transactional_id=%s", reservation.TransactionalID)
		}
	}
	if group.Cooperative != nil {
		if len(reservation.Grants) != len(reservation.Offsets) {
			return errCooperativeProtocolRequired
		}
		grants := make(map[TopicPartition]CooperativeGrant, len(reservation.Grants))
		for _, grant := range reservation.Grants {
			key := TopicPartition{Topic: grant.Partition.Topic, Partition: grant.Partition.Partition}
			if _, duplicate := grants[key]; duplicate || grant.Member != reservation.MemberID {
				return fmt.Errorf("ERROR: cooperative_fenced")
			}
			if err := group.Cooperative.ValidateGrant(registrationEpoch, grant); err != nil {
				return fmt.Errorf("ERROR: cooperative_fenced")
			}
			grants[key] = grant
		}
		for _, offset := range reservation.Offsets {
			if _, ok := grants[TopicPartition{Topic: offset.Topic, Partition: offset.Partition}]; !ok {
				return fmt.Errorf("ERROR: cooperative_fenced")
			}
		}
	} else if response := c.validateMemberGenerationLocked(groupName, reservation.MemberID, reservation.Generation); response != "" {
		return fmt.Errorf("%s", response)
	}
	member := group.Members[reservation.MemberID]
	for _, offset := range reservation.Offsets {
		if !groupAcceptsTopic(group, offset.Topic) || offset.Partition >= groupTopicPartitionCount(group, offset.Topic) {
			return fmt.Errorf("reservation references undeclared group partition")
		}
		owned := false
		for _, assignment := range member.TopicAssignments {
			if assignment.Topic == offset.Topic && assignment.Partition == offset.Partition {
				owned = true
				break
			}
		}
		if len(member.TopicAssignments) == 0 && groupTopicMatches(group.TopicName, offset.Topic) {
			owned = contains(member.Assignments, offset.Partition)
		}
		if !owned {
			return fmt.Errorf("ERROR: NOT_OWNER topic=%s partition=%d member=%s", offset.Topic, offset.Partition, reservation.MemberID)
		}
		current, found := group.getOffsetSafe(offset.Topic, offset.Partition)
		if c.transactionalOffsets != nil {
			if committed, ok := c.transactionalOffsets.CommittedOffset(groupName, offset.Topic, offset.Partition, registrationEpoch); ok && (!found || committed > current) {
				current, found = committed, true
			}
		}
		if found && offset.Offset < current {
			return fmt.Errorf("offset regression topic=%s partition=%d", offset.Topic, offset.Partition)
		}
	}
	next := append(cloneOffsetReservations(group.OffsetReservations), reservation)
	if err := validateOffsetReservations(next); err != nil {
		return err
	}
	if err := c.persistOffsetReservationsLocked(groupName, group, next); err != nil {
		// Preserve the fence even on an ambiguous append error. Otherwise a
		// replacement member could read the old offset before a restart
		// recovered this same reservation as durable authorization.
		group.OffsetReservations = cloneOffsetReservations(next)
		return err
	}
	return nil
}

// ResolveOffsetReservation is called only after the transaction coordinator's
// durable final decision. A commit materializes offsets before releasing the
// reservation; failure keeps stable reads fenced for an idempotent retry.
func (c *Coordinator) ResolveOffsetReservation(groupName string, registrationEpoch uint64, transactionalID, producerID string, producerEpoch int64, committed bool) error {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return err
	}
	defer release()
	if transactionalID == "" || producerID == "" || producerEpoch < 0 || registrationEpoch == 0 {
		return fmt.Errorf("invalid transaction reservation identity")
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	// Deletion cannot pass an outstanding reservation. A durable lifecycle
	// epoch newer than this request therefore proves its fence is obsolete,
	// even if the release ACK or subsequent transaction checkpoint was lost.
	// Never write the old offset into a newly registered incarnation.
	if c.groupEpochs[groupName] > registrationEpoch && !c.lifecyclePending[groupName] {
		return nil
	}
	group := c.groups[groupName]
	if group == nil {
		return fmt.Errorf("group %q not found", groupName)
	}
	group.mu.Lock()
	defer group.mu.Unlock()
	if registrationEpoch == 0 || group.RegistrationEpoch != registrationEpoch {
		return fmt.Errorf("ERROR: group_epoch_mismatch group=%s", groupName)
	}
	if c.lifecyclePending[groupName] {
		return fmt.Errorf("group %q lifecycle update in progress", groupName)
	}
	decision, decided := group.ReservationDecisions[transactionalID]
	if decided {
		if producerEpoch < decision.ProducerEpoch {
			return nil // A completed newer epoch already supersedes this request.
		}
		if producerEpoch == decision.ProducerEpoch {
			if decision.ProducerID != producerID {
				return fmt.Errorf("transaction offset reservation producer fenced")
			}
			if committed != decision.Committed {
				return fmt.Errorf("transaction offset reservation decision conflict")
			}
		}
	}
	index := -1
	for i, reservation := range group.OffsetReservations {
		if reservation.TransactionalID != transactionalID {
			continue
		}
		if reservation.ProducerID != producerID || reservation.ProducerEpoch != producerEpoch {
			return fmt.Errorf("transaction offset reservation producer fenced")
		}
		index = i
		break
	}
	if index < 0 && committed {
		if !decided || decision.ProducerEpoch != producerEpoch {
			return fmt.Errorf("transaction offset reservation missing for commit")
		}
	}
	if index >= 0 && committed {
		byTopic := make(map[string][]OffsetItem)
		for _, offset := range group.OffsetReservations[index].Offsets {
			value := offset.Offset
			if current, ok := group.getOffsetSafe(offset.Topic, offset.Partition); ok && current > value {
				value = current
			}
			byTopic[offset.Topic] = append(byTopic[offset.Topic], OffsetItem{Partition: offset.Partition, Offset: value})
		}
		topics := make([]string, 0, len(byTopic))
		for name := range byTopic {
			topics = append(topics, name)
		}
		sort.Strings(topics)
		for _, name := range topics {
			revision, err := reserveOffsetRevision(group, name)
			if err != nil {
				return err
			}
			items := mergedOffsetSnapshot(group, name, byTopic[name])
			if err := c.writeOffsetSnapshot(groupName, name, registrationEpoch, revision, items); err != nil {
				return err
			}
			if group.OffsetRevisions == nil {
				group.OffsetRevisions = make(map[string]uint64)
			}
			group.OffsetRevisions[name] = revision
			for _, item := range byTopic[name] {
				group.storeOffset(name, item.Partition, item.Offset)
			}
		}
	}
	next := cloneOffsetReservations(group.OffsetReservations)
	if index >= 0 {
		// cloneOffsetReservations sorts the slice, so remove by identity.
		for i, reservation := range next {
			if reservation.TransactionalID == transactionalID {
				next = append(next[:i], next[i+1:]...)
				break
			}
		}
	}
	// Keep the terminal watermark even on an ambiguous append error, while
	// retaining the old input fence until a retry confirms the checkpoint.
	// This also covers abort arriving before its delayed prepare request.
	if group.ReservationDecisions == nil {
		group.ReservationDecisions = make(map[string]OffsetReservationDecision)
	}
	group.ReservationDecisions[transactionalID] = OffsetReservationDecision{ProducerID: producerID, ProducerEpoch: producerEpoch, Committed: committed}
	return c.persistOffsetReservationsLocked(groupName, group, next)
}

func (c *Coordinator) persistOffsetReservationsLocked(groupName string, group *GroupMetadata, reservations []TransactionOffsetReservation) error {
	if !c.authoritativeOffsetWritesEnabled() {
		return fmt.Errorf("durable offset reservation writer unavailable")
	}
	if group.ReservationRevision == ^uint64(0) {
		return fmt.Errorf("reservation revision overflow")
	}
	group.ReservationRevision++
	record := ConsumerMetadataRecord{Version: ConsumerMetadataRecordVersionReservations, Type: ConsumerMetadataRecordOffsetReservations, Group: groupName, Epoch: group.RegistrationEpoch, Revision: group.ReservationRevision, Reservations: cloneOffsetReservations(reservations), ReservationDecisions: cloneReservationDecisions(group.ReservationDecisions), Timestamp: time.Now().UTC()}
	if err := c.writeConsumerMetadataRecord(record); err != nil {
		return err
	}
	group.OffsetReservations = cloneOffsetReservations(reservations)
	return nil
}

func reservedOffsetError(group *GroupMetadata, groupName, topic string, partition int) error {
	for _, reservation := range group.OffsetReservations {
		for _, offset := range reservation.Offsets {
			if offset.Topic == topic && offset.Partition == partition {
				return fmt.Errorf("ERROR: unstable_offset_commit group=%s topic=%s partition=%d transactional_id=%s", groupName, topic, partition, reservation.TransactionalID)
			}
		}
	}
	return nil
}

// GetStableOffset refuses to expose a resume position while its transaction
// has a durable reservation. Unrelated partitions remain available.
func (c *Coordinator) GetStableOffset(groupName, topic string, partition int) (uint64, bool, error) {
	var result [1]stableOffset
	_, err := c.readStableOffsets(groupName, topic, []int{partition}, result[:])
	return result[0].offset, result[0].found, err
}

// GetStableOffsets reads a group's stable next offsets in request order.
// An unstable partition fails the request before any offsets are returned.
func (c *Coordinator) GetStableOffsets(groupName, topic string, partitions []int) ([]uint64, error) {
	results := make([]stableOffset, len(partitions))
	groupFound, err := c.readStableOffsets(groupName, topic, partitions, results)
	if err != nil {
		return nil, err
	}
	if !groupFound {
		return nil, fmt.Errorf("ERROR: group_not_found group=%s", groupName)
	}
	offsets := make([]uint64, len(results))
	for i, result := range results {
		offsets[i] = result.offset
	}
	return offsets, nil
}

type stableOffset struct {
	offset uint64
	found  bool
}

func (c *Coordinator) readStableOffsets(groupName, topic string, partitions []int, results []stableOffset) (bool, error) {
	release, err := c.admitConsumerOperation()
	if err != nil {
		return false, err
	}
	defer release()
	c.mu.RLock()
	defer c.mu.RUnlock()
	group := c.groups[groupName]
	if group == nil {
		return false, nil
	}
	w := &group.offsetReadWindow
	w.mu.RLock()
	if w.active && w.topic == topic {
		defer w.mu.RUnlock()
		for i, partition := range partitions {
			offset, found := w.offsets[partition]
			results[i] = c.resolveStableOffset(groupName, topic, partition, group.RegistrationEpoch, offset, found)
		}
		return true, nil
	}
	w.mu.RUnlock() // Never acquire group.mu while holding the window lock.
	group.mu.RLock()
	defer group.mu.RUnlock()
	for i, partition := range partitions {
		if err := reservedOffsetError(group, groupName, topic, partition); err != nil {
			return true, err
		}
		offset, found := group.getOffsetSafe(topic, partition)
		results[i] = c.resolveStableOffset(groupName, topic, partition, group.RegistrationEpoch, offset, found)
	}
	return true, nil
}

// Caller holds c.mu and either group.mu or an active offset read window, so a
// transaction reservation cannot appear between its check and this lookup.
func (c *Coordinator) resolveStableOffset(groupName, topic string, partition int, registration uint64, offset uint64, found bool) stableOffset {
	if c.transactionalOffsets != nil {
		if committed, ok := c.transactionalOffsets.CommittedOffset(groupName, topic, partition, registration); ok && (!found || committed > offset) {
			offset, found = committed, true
		}
	}
	return stableOffset{offset: offset, found: found}
}
