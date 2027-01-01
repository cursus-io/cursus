package coordinator

import "fmt"

// ConsumerHistoryWork owns only a detached compatibility baseline, never live
// group/member state. Capture without changing admission; scan the independent
// baseline and validate under a publication lease. Work is single-threaded and
// process-local.
type ConsumerHistoryWork struct {
	owner *Coordinator
	stamp consumerMetadataReplayStamp
	proof *Coordinator
}

// ConsumerHistoryAuthority identifies the compatibility baseline and recovery
// state without copying replay state or owning admission. It is process-local.
type ConsumerHistoryAuthority struct {
	owner *Coordinator
	stamp consumerMetadataReplayStamp
}

func (w *ConsumerHistoryWork) Authority() ConsumerHistoryAuthority {
	return ConsumerHistoryAuthority{owner: w.owner, stamp: w.stamp}
}

func (c *Coordinator) TryCaptureConsumerHistoryAuthority() (authority ConsumerHistoryAuthority, err error) {
	err = c.tryWithConsumerHistoryAuthority(func(stamp consumerMetadataReplayStamp) error {
		authority = ConsumerHistoryAuthority{owner: c, stamp: stamp}
		return nil
	})
	return authority, err
}

// TryCaptureConsumerHistoryWork never closes live admission. Nonblocking lock
// acquisition avoids waiting for a writer that needs Raft while a caller is
// observing topology. Only the independent compatibility baseline is copied;
// every authority/restore change is rechecked by the final publication lease.
func (c *Coordinator) TryCaptureConsumerHistoryWork() (work *ConsumerHistoryWork, err error) {
	err = c.tryWithConsumerHistoryAuthority(func(stamp consumerMetadataReplayStamp) error {
		work, err = c.copyConsumerHistoryWorkLocked(stamp, c.offsetTopicPartitionCount, c.offsetTopic)
		return err
	})
	return work, err
}

func (c *Coordinator) tryWithConsumerHistoryAuthority(fn func(consumerMetadataReplayStamp) error) error {
	if c == nil || c.standalone {
		return ErrConsumerMetadataRecoveryStandalone
	}
	if !c.authorityMu.TryLock() {
		return ErrConsumerSnapshotBusy
	}
	defer c.authorityMu.Unlock()
	if !c.mu.TryRLock() {
		return ErrConsumerSnapshotBusy
	}
	defer c.mu.RUnlock()
	if !c.provenanceMu.TryLock() {
		return ErrConsumerSnapshotBusy
	}
	defer c.provenanceMu.Unlock()
	g := &c.consumerAdmission
	if !g.mu.TryLock() {
		return ErrConsumerSnapshotBusy
	}
	if g.unavailableLocked() {
		g.mu.Unlock()
		return ErrConsumerMetadataRecovering
	}
	stamp := consumerMetadataReplayStamp{generation: c.stateImportGeneration, revision: c.authorityRevision, required: g.requiredGeneration}
	g.mu.Unlock()
	if !c.raftCompatibilityKnown || !c.metadataSourcesKnown || c.raftCompatibility == nil {
		return ErrConsumerMetadataBootstrapUnknown
	}
	return fn(stamp)
}

func (c *Coordinator) CaptureConsumerHistoryWork() (*ConsumerHistoryWork, error) {
	stamp, err := c.captureConsumerMetadataReplayStamp()
	if err != nil {
		return nil, err
	}
	c.authorityMu.Lock()
	defer c.authorityMu.Unlock()
	c.mu.RLock()
	count, name := c.offsetTopicPartitionCount, c.offsetTopic
	c.mu.RUnlock()
	c.provenanceMu.Lock()
	defer c.provenanceMu.Unlock()
	return c.copyConsumerHistoryWorkLocked(stamp, count, name)
}

func (c *Coordinator) copyConsumerHistoryWorkLocked(stamp consumerMetadataReplayStamp, count int, name string) (*ConsumerHistoryWork, error) {
	if !c.raftCompatibilityKnown || !c.metadataSourcesKnown || c.raftCompatibility == nil {
		return nil, ErrConsumerMetadataBootstrapUnknown
	}
	baseline := newCompatibilityCoordinator()
	if err := baseline.importStateValidated(c.raftCompatibility.ExportState()); err != nil {
		return nil, err
	}
	for _, partitions := range c.metadataSources {
		for p := range partitions {
			count = max(count, p+1)
		}
	}
	proof := newCompatibilityCoordinator()
	proof.offsetTopic, proof.offsetTopicPartitionCount = name, count
	proof.raftCompatibility, proof.raftCompatibilityKnown, proof.metadataSourcesKnown = baseline, true, true
	proof.checkpointStartOffsets = append([]uint64(nil), c.checkpointStartOffsets...)
	// This private replay-only object has no workers, writer or public admission.
	proof.consumerAdmission.owned, proof.consumerAdmission.lease = true, 1
	return &ConsumerHistoryWork{owner: c, stamp: stamp, proof: proof}, nil
}

func (w *ConsumerHistoryWork) Prepare(source ConsumerMetadataIndexReader, partition int, first, end uint64) (*ConsumerHistoryCompactionPlan, error) {
	return w.PrepareCached(source, partition, first, end, false, nil)
}

// PrepareSweep certifies a prefix for individually durable publications.
func (w *ConsumerHistoryWork) PrepareSweep(source ConsumerMetadataIndexReader, partition int, first, end uint64) (*ConsumerHistoryCompactionPlan, error) {
	return w.PrepareCached(source, partition, first, end, true, nil)
}

// PrepareCached may reuse raw, transaction-free physical prefixes.
func (w *ConsumerHistoryWork) PrepareCached(source ConsumerMetadataIndexReader, partition int, first, end uint64, orderedSweep bool, cache *ConsumerHistoryRawCache) (*ConsumerHistoryCompactionPlan, error) {
	if w == nil || w.proof == nil {
		return nil, fmt.Errorf("missing consumer history work")
	}
	plan, err := w.proof.prepareConsumerHistoryCompaction(source, partition, first, end, orderedSweep, cache)
	if err != nil {
		return nil, err
	}
	plan.owner, plan.stamp, plan.detached = w.owner, w.stamp, true
	return plan, nil
}
