package controller

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

type consumerHistoryCursor struct {
	partition int
	first     uint64
	valid     bool
	idle      consumerHistoryIdleCache
	raw       coordinator.ConsumerHistoryRawCache
}

var errConsumerHistoryReplicaLag = errors.New("consumer history replica temporarily behind commit boundary")

func (c *consumerHistoryCursor) advance(partition int, first uint64) {
	c.partition, c.first, c.valid = partition, first, true
}

// compactConsumerHistory certifies one partition's closed prefix, then publishes
// separately fenced atomic segments. Unsafe subsequences use one segment. Full
// scans and remote transfers never hold consumer admission or the FSM fence.
func (ch *CommandHandler) compactConsumerHistory(ctx context.Context, cursor *consumerHistoryCursor) (result disk.CompactionResult, err error) {
	defer func() {
		outcome := "completed"
		if err != nil {
			outcome = "deferred"
		} else if result.SkippedReason != "" {
			outcome = "skipped"
			metrics.ConsumerHistorySkips.WithLabelValues(result.SkippedReason).Inc()
		}
		metrics.ConsumerHistoryRuns.WithLabelValues(outcome).Inc()
	}()
	if !ch.isDistributed() || ch.Coordinator == nil || ch.TopicManager == nil || !ch.Config.ConsumerHistoryCompactionEnabled {
		result.SkippedReason = "disabled"
		return result, nil
	}
	state := ch.Cluster.RaftManager.GetFSM()
	if reason := ch.consumerHistoryActivationBlock(state); reason != "" {
		result.SkippedReason = reason
		return result, nil
	}
	if err = ch.consumerReadinessError(); err != nil {
		return result, err
	}
	// A newly owned partition needs the recovery lease promptly. Avoid
	// repeatedly scanning or claiming maintenance admission while it loads.
	if !ch.localConsumerOwnershipRecovered() {
		result.SkippedReason = "ownership_recovery_pending"
		return result, nil
	}
	var plan *consumerRecoveryPlan
	phaseStart := time.Now()
	metadata, err := state.ConsumerMetadataRecoverySnapshot()
	if err == nil {
		plan, err = ch.prepareConsumerRecoveryPlan(ctx, metadata, -1, false)
	}
	if plan != nil {
		defer plan.close()
	}
	if err != nil {
		metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("capture").Observe(time.Since(phaseStart).Seconds())
		return result, err
	}
	snapshot := ch.captureConsumerHistoryIdle(ctx, plan)
	cursor.idle.resetFor(snapshot)
	captureElapsed := time.Since(phaseStart)
	var certificate *coordinator.ConsumerHistoryCompactionPlan
	var selected disk.ConsumerHistorySegment
	var segments []disk.ConsumerHistorySegment
	var sweep *coordinator.ConsumerHistorySweep
	target := -1
	unchanged := false
	phaseStart = time.Now()
	err = ch.withConsumerRecoveryPlan(ctx, plan, -1, nil, func(reader *consumerRecoveryReader) error {
		type candidate struct {
			partition int
			segment   disk.ConsumerHistorySegment
		}
		var candidates []candidate
		for p, v := range reader.views {
			if v == nil {
				continue
			}
			if allowed, _ := ch.distributedCompactionAllowed(config.ConsumerOffsetsTopicName, p); !allowed {
				continue
			}
			segments, e := v.ConsumerHistorySegments(ctx, reader.ends[p])
			if e != nil {
				return e
			}
			for _, segment := range segments {
				candidates = append(candidates, candidate{p, segment})
			}
		}
		if len(candidates) == 0 {
			return nil
		}
		chosen := -1
		for i, candidate := range candidates {
			first, end := candidate.segment.Range()
			if candidate.segment.Empty() && !candidate.segment.Prunable() || !candidate.segment.Empty() && cursor.idle.contains(candidate.partition, first, end) {
				continue
			}
			if chosen < 0 {
				chosen = i
			}
			if !cursor.valid || candidate.partition > cursor.partition || candidate.partition == cursor.partition && first > cursor.first {
				chosen = i
				break
			}
		}
		if chosen < 0 {
			unchanged = true
			return nil
		}
		target, selected = candidates[chosen].partition, candidates[chosen].segment
		first, _ := selected.Range()
		for _, candidate := range candidates {
			start, _ := candidate.segment.Range()
			if candidate.partition == target && start >= first {
				segments = append(segments, candidate.segment)
			}
		}
		return nil
	})
	if err != nil {
		metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("capture").Observe(captureElapsed.Seconds())
		return result, err
	}
	if target < 0 {
		metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("capture").Observe(captureElapsed.Seconds())
		result.SkippedReason = "no_eligible_segments"
		if unchanged {
			result.SkippedReason = "unchanged_history"
		}
		return result, nil
	}
	workStart := time.Now()
	work, err := ch.Coordinator.TryCaptureConsumerHistoryWork()
	workElapsed := time.Since(workStart)
	metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("capture").Observe((captureElapsed + workElapsed).Seconds())
	phaseStart = phaseStart.Add(workElapsed)
	if err != nil {
		return result, err
	}
	first, end := selected.Range()
	cursor.advance(target, first)
	var raw *coordinator.ConsumerHistoryRawCache
	if len(plan.missing) == 0 {
		raw = &cursor.raw
	} else {
		cursor.raw = coordinator.ConsumerHistoryRawCache{}
	}
	if len(segments) > 1 {
		_, end = segments[len(segments)-1].Range()
	}
	source := newConsumerHistoryPagedSource(ctx, ch, plan)
	authority := work.Authority()
	source.authority = &authority
	counted := &consumerHistoryCountingReader{ConsumerMetadataIndexReader: source}
	certificate, err = work.PrepareCached(counted, target, first, end, len(segments) > 1, raw)
	if err == nil && len(segments) > 1 {
		var safe bool
		sweep, safe = certificate.Sweep()
		if !safe {
			segments = segments[:1]
			_, end = selected.Range()
			certificate, err = work.PrepareCached(counted, target, first, end, false, raw)
		}
	}
	metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("certify").Observe(time.Since(phaseStart).Seconds())
	if err != nil {
		return result, err
	}
	// A safe no-removal sweep has nothing to publish unless it contains an
	// empty segment eligible for physical reclamation. Cache only a successful
	// complete proof with identical inputs before and after all source reads.
	noWork := certificate.RemovalCount() == 0
	for _, segment := range segments {
		noWork = noWork && !segment.Prunable()
	}
	if noWork {
		if snapshot != nil && snapshot.authority == work.Authority() &&
			snapshot.matches(ch.captureConsumerHistoryIdle(ctx, plan)) {
			cursor.idle.remember(target, first, end)
		}
		last, _ := segments[len(segments)-1].Range()
		cursor.advance(target, last)
		result.SkippedReason = "no_superseded_records"
		return result, nil
	}
	if err = ch.refreshConsumerHistorySources(ctx, plan); err != nil {
		return result, err
	}
	phaseStart = time.Now()
	var previousPublication time.Duration
	for _, segment := range segments {
		first, end := segment.Range()
		if sweep != nil {
			certificate, err = sweep.Segment(first, end)
			if err != nil {
				break
			}
			if certificate.RemovalCount() == 0 && !segment.Prunable() {
				if err = sweep.SkipUnchanged(certificate); err != nil {
					break
				}
				cursor.advance(target, first)
				continue
			}
		}
		if err = waitConsumerHistoryPublication(ctx, previousPublication); err != nil {
			break
		}
		var part disk.CompactionResult
		publicationStart := time.Now()
		part, err = ch.publishConsumerHistorySegment(ctx, plan, target, segment, certificate, sweep)
		previousPublication = time.Since(publicationStart)
		// A later segment can defer after earlier durable publications. Account
		// those successes even when the overall sweep returns an error. Failed
		// rewrites return no removed records and cannot certify saved bytes.
		metrics.ConsumerHistoryRemovedRecords.Add(float64(part.RecordsRemoved))
		if part.RecordsRemoved > 0 && part.BytesBefore > part.BytesAfter {
			metrics.ConsumerHistoryRemovedBytes.Add(float64(part.BytesBefore - part.BytesAfter))
		}
		result.SegmentsScanned += part.SegmentsScanned
		result.SegmentsRewritten += part.SegmentsRewritten
		result.RecordsScanned += part.RecordsScanned
		result.RecordsRemoved += part.RecordsRemoved
		result.BytesBefore += part.BytesBefore
		result.BytesAfter += part.BytesAfter
		if err != nil {
			break
		}
		cursor.advance(target, first)
	}
	metrics.ConsumerHistoryPhaseSeconds.WithLabelValues("publish").Observe(time.Since(phaseStart).Seconds())
	return result, err
}

// An ordered sweep must not immediately reacquire exclusive admission for each
// segment. Give foreground requests and ownership recovery at least twice
// the preceding publication time, with a floor that also covers short writes.
// The certificate is still validated after the pause; no lock or lease is held.
func (ch *CommandHandler) consumerHistoryActivationBlock(state *fsm.BrokerFSM) string {
	if state == nil {
		return "cluster_metadata_unavailable"
	}
	if errors.Is(ch.Coordinator.ValidateConsumerMetadataBootstrapEligibility(0), coordinator.ErrConsumerMetadataBootstrapUnknown) {
		return "unknown_recovery_authority"
	}
	if !state.ConsumerHistoryEnabled() || !state.ConsumerMetadataRoutingEnabled() {
		return "activation_pending"
	}
	return ""
}

func waitConsumerHistoryPublication(ctx context.Context, previous time.Duration) error {
	if previous == 0 {
		return ctx.Err()
	}
	wait := max(100*time.Millisecond, 2*previous)
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (ch *CommandHandler) publishConsumerHistorySegment(ctx context.Context, plan *consumerRecoveryPlan, target int, selected disk.ConsumerHistorySegment, certificate *coordinator.ConsumerHistoryCompactionPlan, sweep *coordinator.ConsumerHistorySweep) (result disk.CompactionResult, err error) {
	state := ch.Cluster.RaftManager.GetFSM()
	err = retryConsumerHistoryFence(ctx, func() (bool, error) {
		entered := false
		e := ch.withConsumerHistoryFence(ctx, func(metadata []fsm.PartitionMetadata) error {
			entered = true
			if !state.ConsumerHistoryEnabled() || !state.ConsumerMetadataRoutingEnabled() {
				return fmt.Errorf("consumer history activation changed")
			}
			if certificate.HasTransactionRemovals() && !state.ConsumerTransactionHistoryEnabled() {
				return fmt.Errorf("consumer transaction history activation pending")
			}
			if e := ch.validateConsumerRecoveryPlan(plan, metadata); e != nil {
				return e
			}
			if allowed, reason := ch.distributedCompactionAllowed(config.ConsumerOffsetsTopicName, target); !allowed {
				if reason == "replica_not_caught_up" {
					return fmt.Errorf("%w: consumer history replica gate: %s", errConsumerHistoryReplicaLag, reason)
				}
				return fmt.Errorf("consumer history replica gate: %s", reason)
			}
			return plan.local[target].WithConsumerHistoryInstallation(ctx, func(view *topic.PartitionReadView, install func(disk.ConsumerHistorySegment, disk.ConsumerHistoryRemovalCertificate) (disk.CompactionResult, error)) error {
				return ch.withConsumerRecoveryPlan(ctx, plan, target, view, func(reader *consumerRecoveryReader) error {
					reader.ends[target] = metadata[target].CommittedHWM
					if e := ch.Coordinator.ValidateConsumerHistoryCompaction(consumerHistorySource{reader}, certificate); e != nil {
						return e
					}
					var e error
					if certificate.RemovalCount() != 0 || selected.Prunable() {
						selected, e = view.RefreshConsumerHistorySegment(ctx, selected)
						if e != nil {
							return e
						}
						result, e = install(selected, certificate)
						if e != nil {
							return e
						}
					}
					if sweep != nil {
						identity, e := (consumerHistorySource{reader}).ConsumerMetadataIndexIdentity(target)
						if e != nil {
							return e
						}
						return sweep.Published(certificate, identity)
					}
					return nil
				})
			})
		})
		if errors.Is(e, topic.ErrConsumerHistoryBusy) || errors.Is(e, errConsumerHistoryReplicaLag) {
			// The partition callback never ran. Release both admission and the
			// FSM fence before retrying so an in-flight replication decision can
			// apply and release its partition mutation gate. A temporarily
			// lagging commit boundary also precedes installation: release both
			// fences and recheck them before reusing the completed certificate.
			return false, fsm.ErrConsumerMetadataFencePending
		}
		return entered, e
	})
	return result, err
}

// Reuse the scanned certificate only when publication never entered the FSM
// fence. Each retry releases admission first. Once validation or storage starts,
// any failure discards the plan; no partial publication is retried blindly.
func retryConsumerHistoryFence(ctx context.Context, attempt func() (bool, error)) error {
	var err error
	for tries := 0; tries < 16; tries++ {
		if e := ctx.Err(); e != nil {
			return e
		}
		var entered bool
		entered, err = attempt()
		if entered || !errors.Is(err, fsm.ErrConsumerMetadataFencePending) || tries == 15 {
			return err
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

type consumerHistoryCountingReader struct {
	coordinator.ConsumerMetadataIndexReader
	records, bytes int64
}

func (r *consumerHistoryCountingReader) observe(messages []types.Message) {
	r.records += int64(len(messages))
	var bytes int64
	for _, m := range messages {
		bytes += int64(len(m.Key) + len(m.Payload))
	}
	r.bytes += bytes
	metrics.ConsumerHistoryReadRecords.Add(float64(len(messages)))
	metrics.ConsumerHistoryReadPayloadBytes.Add(float64(bytes))
}
func (r *consumerHistoryCountingReader) ReadCommittedConsumerMetadata(topic string, p int, offset uint64, max int) ([]types.Message, error) {
	messages, err := r.ConsumerMetadataIndexReader.ReadCommittedConsumerMetadata(topic, p, offset, max)
	r.observe(messages)
	return messages, err
}
func (r *consumerHistoryCountingReader) ReadRawConsumerMetadataIndex(p int, offset uint64, max int) ([]types.Message, error) {
	messages, err := r.ConsumerMetadataIndexReader.ReadRawConsumerMetadataIndex(p, offset, max)
	r.observe(messages)
	return messages, err
}

func (ch *CommandHandler) withConsumerHistoryFence(ctx context.Context, fn func([]fsm.PartitionMetadata) error) error {
	if !ch.localConsumerOwnershipRecovered() {
		return ErrConsumerRecoveryPending
	}
	release, err := ch.Coordinator.TryBeginConsumerHistoryPublication(ctx)
	if errors.Is(err, coordinator.ErrConsumerSnapshotBusy) {
		return fsm.ErrConsumerMetadataFencePending
	}
	if err != nil {
		return err
	}
	defer release()
	if !ch.groupRecoveryReloadMu.TryLock() {
		return ErrConsumerRecoveryPending
	}
	defer ch.groupRecoveryReloadMu.Unlock()
	if err := ch.consumerHistoryRecoveryReady(); err != nil {
		return err
	}
	return ch.Cluster.RaftManager.GetFSM().WithConsumerMetadataRecoveryFence(fn)
}

func (ch *CommandHandler) consumerHistoryRecoveryReady() error {
	r := ch.Coordinator.ConsumerRecoveryRequirement()
	if r.Pending() || r.Installing || r.Failure != nil {
		return ErrConsumerRecoveryPending
	}
	return nil
}

func (ch *CommandHandler) startConsumerHistoryMonitor(ctx context.Context) error {
	if !ch.Config.ConsumerHistoryCompactionEnabled {
		return nil
	}
	ctx, finish, err := ch.beginMonitor(ctx, "consumer-history")
	if err != nil {
		return err
	}
	go func() {
		defer finish()
		interval := time.Duration(ch.Config.CompactionCheckIntervalMS) * time.Millisecond
		if interval < time.Second {
			interval = time.Second
		}
		timer := time.NewTimer(interval)
		defer timer.Stop()
		cursor := consumerHistoryCursor{}
		delay := interval
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				start := time.Now()
				result, err := ch.compactConsumerHistory(ctx, &cursor)
				if err != nil {
					util.Warn("Consumer history compaction deferred: %v", err)
				} else if result.RecordsRemoved > 0 {
					util.Info("Consumer history compaction removed=%d bytes_before=%d bytes_after=%d elapsed=%s", result.RecordsRemoved, result.BytesBefore, result.BytesAfter, time.Since(start))
				}
				// A long pass must not consume an already queued ticker event.
				// Back off expensive unsuccessful certifications so continuing
				// writes cannot immediately trigger another complete replay.
				delay = nextConsumerHistoryDelay(interval, delay, result, err)
				wait := delay
				if delay > interval {
					spread := min(delay/4, 30*time.Second-delay)
					if spread > 0 {
						// #nosec G404 -- Retry jitter is not security-sensitive randomness.
						wait += time.Duration(rand.Int64N(int64(spread)))
					}
				}
				timer.Reset(wait)
			}
		}
	}()
	return nil
}

func nextConsumerHistoryDelay(interval, previous time.Duration, result disk.CompactionResult, err error) time.Duration {
	// Successful reclamation and cheap idle checks keep the configured cadence.
	if result.SegmentsRewritten > 0 || result.RecordsRemoved > 0 ||
		(err == nil && result.SkippedReason != "no_superseded_records") {
		return interval
	}
	const maximum = 30 * time.Second
	if interval >= maximum {
		return interval
	}
	return min(maximum, 2*max(interval, previous))
}
