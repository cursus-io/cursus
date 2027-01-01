package disk

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/util"
)

type retentionLimits struct {
	hours int
	bytes int64
}

type ReadSession struct {
	File      *os.File
	handler   *DiskHandler
	closeOnce sync.Once
	closeErr  error
}

func (s *ReadSession) Close() error {
	s.closeOnce.Do(func() {
		atomic.AddInt32(&s.handler.activeReaders, -1)
		s.closeErr = s.File.Close()
		s.handler.replacementMu.RUnlock()
	})
	return s.closeErr
}

func (d *DiskHandler) OpenForRead(offset uint64) (*ReadSession, error) {
	d.replacementMu.RLock()
	atomic.AddInt32(&d.activeReaders, 1)
	path, _, err := d.findSegmentForOffset(offset)
	if err != nil {
		atomic.AddInt32(&d.activeReaders, -1)
		d.replacementMu.RUnlock()
		return nil, err
	}

	// #nosec G304 -- path is selected from DiskHandler's validated segment inventory.
	f, err := os.Open(path)
	if err != nil {
		atomic.AddInt32(&d.activeReaders, -1)
		d.replacementMu.RUnlock()
		return nil, err
	}

	return &ReadSession{
		File:    f,
		handler: d,
	}, nil
}

// SetRetentionPolicy applies topic-level limits. Zero means inherit the broker default.
func (d *DiskHandler) SetRetentionPolicy(hours int, bytes int64) {
	d.maintenanceMu.Lock()
	defer d.maintenanceMu.Unlock()

	d.retentionMu.Lock()
	defer d.retentionMu.Unlock()

	if d.internalMetadata {
		d.retentionPolicy = retentionLimits{}
		d.retentionConfigured = true
		return
	}
	if hours == 0 {
		hours = d.retentionDefaults.hours
	}
	if bytes == 0 {
		bytes = d.retentionDefaults.bytes
	}
	d.retentionPolicy = retentionLimits{hours: hours, bytes: bytes}
	d.retentionConfigured = true
}

// SetCleanupPolicy changes the maintenance policy for this partition.
func (d *DiskHandler) SetCleanupPolicy(policy string) {
	normalized, ok := config.NormalizeCleanupPolicy(policy)
	if !ok {
		normalized = config.CleanupPolicyDelete
	}
	if d.internalMetadata {
		normalized = config.CleanupPolicyCompact
	}
	d.maintenanceMu.Lock()
	defer d.maintenanceMu.Unlock()

	d.retentionMu.Lock()
	d.cleanupPolicy = normalized
	d.retentionMu.Unlock()
}

// SetStoragePolicy atomically applies topic cleanup and retention settings.
func (d *DiskHandler) SetStoragePolicy(cleanupPolicy string, hours int, bytes int64) {
	normalized, ok := config.NormalizeCleanupPolicy(cleanupPolicy)
	if !ok {
		normalized = config.CleanupPolicyDelete
	}
	if d.internalMetadata {
		normalized = config.CleanupPolicyCompact
	}
	d.maintenanceMu.Lock()
	defer d.maintenanceMu.Unlock()

	d.retentionMu.Lock()
	defer d.retentionMu.Unlock()
	if d.internalMetadata {
		d.retentionPolicy = retentionLimits{}
		d.retentionConfigured = true
		d.cleanupPolicy = config.CleanupPolicyCompact
		return
	}
	if hours == 0 {
		hours = d.retentionDefaults.hours
	}
	if bytes == 0 {
		bytes = d.retentionDefaults.bytes
	}
	d.retentionPolicy = retentionLimits{hours: hours, bytes: bytes}
	d.retentionConfigured = true
	d.cleanupPolicy = normalized
}

func (d *DiskHandler) CleanupPolicy() string {
	d.retentionMu.RLock()
	defer d.retentionMu.RUnlock()
	if d.cleanupPolicy == "" {
		return config.CleanupPolicyDelete
	}
	return d.cleanupPolicy
}

func (d *DiskHandler) RetentionPolicy() (int, int64) {
	d.retentionMu.RLock()
	defer d.retentionMu.RUnlock()
	return d.retentionPolicy.hours, d.retentionPolicy.bytes
}

func (d *DiskHandler) effectiveRetention(cfg *config.Config) retentionLimits {
	if d.internalMetadata {
		return retentionLimits{}
	}
	d.retentionMu.RLock()
	defer d.retentionMu.RUnlock()
	if d.retentionConfigured {
		return d.retentionPolicy
	}
	if cfg == nil {
		return retentionLimits{}
	}
	return retentionLimits{hours: cfg.RetentionHours, bytes: cfg.RetentionBytes}
}

func (d *DiskHandler) EnforceRetention(cfg *config.Config) {
	if d.internalMetadata {
		return
	}
	boundary, release, err := d.retentionBoundary()
	if err != nil {
		metrics.RecordRetentionHold("partition_unavailable")
		return
	}
	defer release()
	// Compaction may hold maintenanceMu while sampling a partition gate. Never
	// wait for it while retaining the partition visibility/commit locks.
	if !d.maintenanceMu.TryLock() {
		return
	}
	defer d.maintenanceMu.Unlock()
	if d.writeAvailabilityError() != nil {
		return
	}
	if !config.HasCleanupPolicy(d.CleanupPolicy(), config.CleanupPolicyDelete) {
		return
	}
	if atomic.LoadInt32(&d.activeReaders) > 0 {
		util.Debug("Retention skipped: %d active readers", atomic.LoadInt32(&d.activeReaders))
		return
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.snapshotVersions) > 0 && d.snapshotGeneration != d.contentGenerationLocked() {
		d.snapshotVersions = nil
		d.snapshotGeneration = ContentGeneration{}
		d.snapshotFileInfo = nil
		d.retentionTimes = nil
	}
	if len(d.snapshotVersions) > 0 {
		info, err := os.Stat(d.snapshotRetentionFilePath())
		if err != nil || !sameRetentionFileInfo(d.snapshotFileInfo, info) {
			d.snapshotVersions = nil
			d.snapshotGeneration = ContentGeneration{}
			d.snapshotFileInfo = nil
			d.retentionTimes = nil
		}
	}

	if atomic.LoadInt32(&d.activeReaders) > 0 {
		return
	}

	pattern := d.BaseName + "_segment_*.log"
	files, err := filepath.Glob(pattern)
	if err != nil {
		util.Error("retention glob failed: %v", err)
	}
	if len(files) <= 1 {
		return
	}
	sort.Strings(files)

	type fileMeta struct {
		path string
		info os.FileInfo
	}
	var metas []fileMeta
	var totalSize int64
	for _, f := range files {
		if info, err := os.Stat(f); err == nil {
			metas = append(metas, fileMeta{f, info})
			totalSize += info.Size()
		}
	}

	now := d.timeNow()
	limits := d.effectiveRetention(cfg)

	for i := 0; i < len(metas)-1; i++ {
		meta := metas[i]
		nextBase, parseErr := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(metas[i+1].path, d.BaseName+"_segment_"), ".log"), 10, 64)
		if parseErr != nil || nextBase > boundary {
			metrics.RecordRetentionHold("committed_boundary")
			break
		}

		if meta.info.Mode().Perm() != 0400 {
			_ = os.Chmod(meta.path, 0o400)
			indexPath := strings.TrimSuffix(meta.path, ".log") + ".index"
			_ = os.Chmod(indexPath, 0o400)
			util.Debug("Segment %s secured (read-only)", filepath.Base(meta.path))
		}

		isExpired := d.timeExpiredLocked(meta.path, meta.info, now, limits.hours)
		isOverCapacity := limits.bytes > 0 && totalSize > limits.bytes
		if isExpired || isOverCapacity {
			evidence := d.segmentTimeLocked(meta.path, meta.info)
			if evidence.err != nil || evidence.protected {
				if evidence.err != nil {
					metrics.RecordRetentionHold("corrupt_data")
				} else {
					metrics.RecordRetentionHold("event_history")
				}
				break
			}
			fileSize := meta.info.Size()
			// Prefix deletion preserves evidence for untouched remaining segments.
			summaries := d.retentionTimes
			if err := d.markAsDeletedLocked(meta.path); err == nil {
				if len(d.snapshotVersions) > 0 {
					d.snapshotGeneration = d.contentGenerationLocked()
				}
				delete(summaries, meta.path)
				d.retentionTimes = summaries
				totalSize -= fileSize
			} else {
				util.Debug("retention failed to delete %s: %v", meta.path, err)
				break
			}
		} else {
			break
		}
	}
}

// markAsDeletedLocked requires maintenanceMu and mu to serialize segment
// membership, reader invalidation and derived lineage with concurrent syncs.
func (d *DiskHandler) markAsDeletedLocked(logPath string) (err error) {
	prefix := d.BaseName + "_segment_"
	if !strings.HasPrefix(logPath, prefix) || !strings.HasSuffix(logPath, ".log") {
		return fmt.Errorf("invalid segment path: %s", logPath)
	}
	numStr := strings.TrimSuffix(strings.TrimPrefix(logPath, prefix), ".log")
	segmentOffset, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil {
		return fmt.Errorf("failed to parse offset from filename %s: %w", filepath.Base(logPath), err)
	}
	if err := d.segmentReaders.invalidate(segmentOffset); err != nil {
		return fmt.Errorf("invalidate retained segment %d reader: %w", segmentOffset, err)
	}
	d.lineage = nil

	deletedLogPath := logPath + ".deleted"
	indexPath := logPath[:len(logPath)-4] + ".index"
	deletedIndexPath := indexPath + ".deleted"
	renamedIndex := false
	if err := d.advanceContentGenerationLocked(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = d.markWriteUnavailable(err)
		}
	}()

	if _, err := os.Stat(indexPath); err == nil {
		_ = os.Chmod(indexPath, 0o600)
		if err := os.Rename(indexPath, deletedIndexPath); err != nil {
			return fmt.Errorf("rename index tombstone: %w", err)
		}
		renamedIndex = true
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat index for deletion: %w", err)
	}

	_ = os.Chmod(logPath, 0o600)
	if err := os.Rename(logPath, deletedLogPath); err != nil {
		if renamedIndex {
			_ = os.Rename(deletedIndexPath, indexPath)
		}
		return err
	}
	if err := cleanupCompactionMarkersForLog(logPath, -1); err != nil {
		util.Warn("failed to remove compaction marker for %s: %v", logPath, err)
	}
	d.forgetCompactedSegment(segmentOffset)

	for i, s := range d.segments {
		if s == segmentOffset {
			d.segments = append(d.segments[:i], d.segments[i+1:]...)
			break
		}
	}

	directory := filepath.Dir(logPath)
	syncErr := syncDirectory(directory)
	for _, tombstone := range []string{deletedLogPath, deletedIndexPath} {
		_ = os.Chmod(tombstone, 0o600)
		if err := os.Remove(tombstone); err != nil && !os.IsNotExist(err) {
			util.Warn("failed to purge segment tombstone %s: %v", tombstone, err)
		}
	}
	if err := syncDirectory(directory); err != nil && syncErr == nil {
		syncErr = err
	}
	return syncErr
}

func cleanupDeletedSegments(base string) error {
	paths, err := filepath.Glob(base + "_segment_*.deleted")
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return nil
	}
	for _, path := range paths {
		_ = os.Chmod(path, 0o600)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove tombstone %s: %w", path, err)
		}
	}
	return syncDirectory(filepath.Dir(base))
}

func (d *DiskHandler) retentionLoop(cfg *config.Config) {
	retentionInterval := cfg.RetentionCheckIntervalMS
	if retentionInterval <= 0 {
		retentionInterval = 300000
	}
	compactionInterval := cfg.CompactionCheckIntervalMS
	if compactionInterval <= 0 {
		compactionInterval = 300000
	}

	retentionTicker := time.NewTicker(time.Duration(retentionInterval) * time.Millisecond)
	compactionTicker := time.NewTicker(time.Duration(compactionInterval) * time.Millisecond)
	defer retentionTicker.Stop()
	defer compactionTicker.Stop()

	for {
		select {
		case <-retentionTicker.C:
			d.EnforceRetention(cfg)
		case <-compactionTicker.C:
			result, err := d.EnforceCompaction()
			d.recordCompactionPass(result, err)
		case <-d.done:
			return
		}
	}
}

func (d *DiskHandler) recordCompactionPass(result CompactionResult, err error) {
	if err != nil {
		class := compactionErrorClass(err)
		metrics.LogCompactionRuns.WithLabelValues("error", class).Inc()
		if d.transitionCompactionFailure(class) {
			util.Error("log compaction entered failure state for %s class=%s: %v", d.BaseName, class, err)
		}
		return
	}
	reason := boundedCompactionReason(result.SkippedReason)
	status := "completed"
	if reason != "none" {
		status = "skipped"
	}
	metrics.LogCompactionRuns.WithLabelValues(status, reason).Inc()
	d.compactionStateMu.Lock()
	previous := d.compactionFailure
	d.compactionFailure = ""
	d.compactionStateMu.Unlock()
	if previous != "" {
		util.Info("log compaction recovered for %s previous_class=%s", d.BaseName, previous)
	}
}

func (d *DiskHandler) transitionCompactionFailure(class string) bool {
	d.compactionStateMu.Lock()
	defer d.compactionStateMu.Unlock()
	changed := d.compactionFailure != class
	d.compactionFailure = class
	return changed
}

func compactionErrorClass(err error) string {
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "permission"):
		return "permission"
	case strings.Contains(message, "sync"):
		return "sync"
	case strings.Contains(message, "corrupt"), strings.Contains(message, "invalid"), strings.Contains(message, "decode"):
		return "corrupt_segment"
	case strings.Contains(message, "active segment"):
		return "active_segment"
	default:
		return "storage"
	}
}

func boundedCompactionReason(reason string) string {
	switch reason {
	case "", "none":
		return "none"
	case "policy_disabled", "distributed_internal_metadata", "distributed_gate_unavailable",
		"distributed_gate_closed", "cluster_gate_unavailable", "cluster_metadata_unavailable",
		"partition_metadata_unavailable", "topic_definition_unavailable", "topic_policy_mismatch",
		"partition_closed", "local_uncommitted_tail",
		"local_replica_not_in_sync", "replica_not_caught_up", "replica_not_active",
		"mixed_broker_protocol", "topic_lifecycle_mismatch", "active_readers",
		"no_closed_segments", "no_superseded_records", "dirty_ratio":
		return reason
	default:
		return "other"
	}
}
