package disk

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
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
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
	"golang.org/x/exp/mmap"
)

const MaxMessageSize = util.MaxMessageSize

type DiskHandler struct {
	retentionClockAnchor  time.Time
	retentionTimeEnabled  bool
	retentionTimes        map[string]segmentTimeSummary // mu; derived, never authoritative
	retentionTimeWork     RetentionTimeWork             // mu
	retentionClock        func() time.Time              // immutable after construction
	snapshotRetentionMode string
	snapshotVersions      map[string]uint64 // mu; locally validated snapshots
	snapshotGeneration    ContentGeneration // mu; invalidated by prefix rewrites
	snapshotFileInfo      os.FileInfo       // mu; changed files revoke cached proof
	retentionGuardMu      sync.RWMutex
	retentionGuard        func() (uint64, func(), error)
	BaseName              string
	SegmentSize           uint64
	IndexSize             uint64
	CurrentOffset         uint64
	AbsoluteOffset        uint64
	CurrentSegment        uint64
	segments              []uint64
	topicName             string
	partitionID           int
	// Protected by mu. Unlike allocated AbsoluteOffset or regressing
	// FlushedOffset, writtenTail remembers every successfully written offset.
	writtenTail       uint64
	contentRevision   uint64
	contentPins       int
	runtimeFilesMu    sync.Mutex // only acquired by storage observation
	runtimeFilesCache runtimeFileCache
	// Protected by mu and ioMu. A successful synchronous write or checkpoint sync supplies
	// this proof for avoiding duplicate syncs of the same file and tail.
	syncedBatch committedDataSync

	indexFile         *os.File
	indexWriter       *bufio.Writer
	indexMapper       *mmap.ReaderAt
	indexInterval     uint64
	indexBytesWritten uint64
	indexMu           sync.RWMutex
	activeReaders     int32
	lastIndexPosition uint64

	FlushedOffset uint64 // last offset confirmed written to disk

	writeCh     chan types.DiskMessage
	done        chan struct{}
	flushSignal chan flushRequest
	onSyncMu    sync.RWMutex
	onSync      func(uint64)

	batchSize      int
	linger         time.Duration
	writeTimeout   time.Duration
	syncIntervalMS int

	segmentRollTime  time.Duration
	segmentCreatedAt time.Time

	retentionMu            sync.RWMutex
	retentionDefaults      retentionLimits
	retentionPolicy        retentionLimits
	retentionConfigured    bool
	cleanupPolicy          string
	minCleanableDirtyRatio float64
	distributed            bool
	internalMetadata       bool

	maintenanceMu sync.Mutex
	// replacementMu excludes physical replacement for the entire raw read session.
	replacementMu           sync.RWMutex
	bootstrapPending        atomic.Bool
	bootstrapInstalled      atomic.Bool
	bootstrapLimitsMu       sync.RWMutex
	bootstrapLimits         BootstrapLimits
	compactionMu            sync.RWMutex
	compactedSegments       map[uint64]int64
	compactionGateMu        sync.RWMutex
	compactionGate          func() (bool, string)
	compactionStateMu       sync.Mutex
	compactionFailure       string
	segmentReaders          *segmentReaderCache
	mu                      sync.Mutex    // metadata(offset, segment), file handler(d.file)
	ioMu                    sync.Mutex    // bufio.Writer, flush
	lineage                 *lineageIndex // immutable published scalar view, protected by mu
	lineageMu               sync.Mutex    // builder gate, always acquired BEFORE storage locks
	retainedPageMu          sync.Mutex    // page gate, always acquired BEFORE storage locks
	retainedPageWork        RetainedPageWork
	retainedPrefixMu        sync.Mutex // builder gate, acquired before storage locks
	retainedPrefixWork      RetainedPrefixWork
	retainedPrefixes        []retainedPrefixCheckpoint
	consumerHistoryPrefixes []retainedPrefixCheckpoint // same builder gate, separate digest domain

	historyEvidenceGeneration ContentGeneration   // guarded by retainedPrefixMu
	historyEvidenceFiles      map[string][32]byte // authenticated companion checksums

	retainedBootstrapWorkMu sync.Mutex
	retainedBootstrapWork   RetainedBootstrapWork
	retainedCursors         []rawFrameCursor
	lineageProgress         *lineageBuild // owned exclusively by lineageMu
	lineageRequests         chan struct{}
	lineageSyncFn           func(*os.File) error // optional sidecar sync test seam
	// A nil index remains uninitialized until an explicit proof request. Failed
	// background publication also waits for explicit recovery. Protected by mu.
	lineageAutoSuppressed bool

	// appendMu serializes automatic offset allocation through its write.
	appendMu sync.Mutex

	writeFailureMu sync.RWMutex
	writeFailure   error
	transientMu    sync.RWMutex
	transientWrite error
	headroom       *diskHeadroomGuard
	syncFileFn     func(*os.File) error

	file   *os.File
	writer *bufio.Writer

	closeOnce   sync.Once
	closeErr    error
	shutdownErr error
	shutdownMu  sync.Mutex
	shutdown    sync.WaitGroup
	storageLock *StorageLock
}

func (d *DiskHandler) recordShutdownError(err error) {
	if err == nil {
		return
	}
	d.shutdownMu.Lock()
	d.shutdownErr = errors.Join(d.shutdownErr, err)
	d.shutdownMu.Unlock()
}

func (d *DiskHandler) shutdownError() error {
	d.shutdownMu.Lock()
	defer d.shutdownMu.Unlock()
	return d.shutdownErr
}

// syncAuthoritativeDirectory is a seam for verifying that newly created log
// and index directory entries cross a filesystem durability boundary. Keep the
// operating-system implementation in syncDirectory so compaction and retention
// continue to share the same primitive.
var syncAuthoritativeDirectory = syncDirectory

func (d *DiskHandler) SetOnSync(callback func(uint64)) {
	d.onSyncMu.Lock()
	defer d.onSyncMu.Unlock()
	d.onSync = callback
}

func (d *DiskHandler) notifySync(offset uint64) {
	d.onSyncMu.RLock()
	callback := d.onSync
	d.onSyncMu.RUnlock()
	if callback != nil {
		callback(offset)
	}
}

func (d *DiskHandler) syncFile(file *os.File) error {
	if d.syncFileFn != nil {
		return d.syncFileFn(file)
	}
	return file.Sync()
}

func (d *DiskHandler) markWriteUnavailable(err error) error {
	if err == nil {
		return nil
	}
	d.writeFailureMu.Lock()
	if d.writeFailure == nil {
		d.writeFailure = err
	}
	failure := d.writeFailure
	d.writeFailureMu.Unlock()
	return fmt.Errorf("disk handler write unavailable until restart: %w", failure)
}

func (d *DiskHandler) writeAvailabilityError() error {
	if d.bootstrapPending.Load() {
		return ErrBootstrapPending
	}
	d.writeFailureMu.RLock()
	failure := d.writeFailure
	d.writeFailureMu.RUnlock()
	if failure == nil {
		return nil
	}
	return fmt.Errorf("disk handler write unavailable until restart: %w", failure)
}

func (d *DiskHandler) recordTransientWriteFailure(err error) error {
	d.transientMu.Lock()
	d.transientWrite = err
	d.transientMu.Unlock()
	return err
}

func (d *DiskHandler) clearTransientWriteFailure() {
	d.transientMu.Lock()
	d.transientWrite = nil
	d.transientMu.Unlock()
}

func (d *DiskHandler) transientWriteError() error {
	d.transientMu.RLock()
	err := d.transientWrite
	d.transientMu.RUnlock()
	return err
}

func (d *DiskHandler) ensureWriteHeadroom(required uint64) error {
	_, err := d.headroom.reserve(required, false)
	if err != nil {
		return d.recordTransientWriteFailure(err)
	}
	d.clearTransientWriteFailure()
	return nil
}

func (d *DiskHandler) GetActiveReaders() int32 {
	return atomic.LoadInt32(&d.activeReaders)
}

func NewDiskHandler(cfg *config.Config, topicName string, partitionID int) (*DiskHandler, error) {
	return newDiskHandler(cfg, topicName, partitionID, cfg.CleanupPolicy, retentionLimits{
		hours: cfg.RetentionHours,
		bytes: cfg.RetentionBytes,
	})
}

func newDiskHandlerWithPolicy(cfg *config.Config, topicName string, partitionID int, cleanupPolicy string, retentionHours int, retentionBytes int64) (*DiskHandler, error) {
	if cleanupPolicy == "" {
		cleanupPolicy = cfg.CleanupPolicy
	}
	if retentionHours == 0 {
		retentionHours = cfg.RetentionHours
	}
	if retentionBytes == 0 {
		retentionBytes = cfg.RetentionBytes
	}
	return newDiskHandler(cfg, topicName, partitionID, cleanupPolicy, retentionLimits{
		hours: retentionHours,
		bytes: retentionBytes,
	})
}

func newDiskHandler(cfg *config.Config, topicName string, partitionID int, cleanupPolicy string, initialRetention retentionLimits) (*DiskHandler, error) {
	bootstrapLimits, err := BootstrapLimitsFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	base := fmt.Sprintf("%s%c%s%cpartition_%d", cfg.LogDir, os.PathSeparator, topicName, os.PathSeparator, partitionID)
	if err := os.MkdirAll(filepath.Dir(base), 0o750); err != nil {
		return nil, err
	}
	storageLock, err := lockStorageFile(base + ".lock")
	if err != nil {
		return nil, err
	}
	initialized := false
	defer func() {
		if !initialized {
			_ = storageLock.Close()
		}
	}()

	internalMetadata := topicName == config.ConsumerOffsetsTopicName
	tempDh := &DiskHandler{BaseName: base}
	pendingBootstrap, err := recoverPendingBootstrap(base)
	if err != nil {
		return nil, fmt.Errorf("recover pending bootstrap: %w", err)
	}
	// Recovery must run before generic compaction-temp cleanup because a pending
	// compacted range still owns its staged .range.compacting files.
	if err := recoverPendingCompactedRange(base); err != nil {
		return nil, fmt.Errorf("recover pending compacted replica range: %w", err)
	}
	if err := cleanupDeletedSegments(base); err != nil {
		return nil, fmt.Errorf("cleanup deleted segment tombstones: %w", err)
	}
	if err := cleanupCompactionTemps(base); err != nil {
		return nil, fmt.Errorf("cleanup compaction temporary files: %w", err)
	}
	compactedSegments, markerErr := loadCompactionMarkers(base)
	if markerErr != nil {
		return nil, fmt.Errorf("load compaction markers: %w", markerErr)
	}
	pattern := base + "_segment_*.log"
	files, _ := filepath.Glob(pattern)
	sort.Strings(files)

	var currentSegmentBase uint64
	prefix := fmt.Sprintf("partition_%d_segment_", partitionID)
	var recovery segmentRecovery

	if len(files) > 0 {
		lastFile := files[len(files)-1]
		fileName := filepath.Base(lastFile)

		if strings.HasPrefix(fileName, prefix) {
			numStr := fileName[len(prefix) : len(fileName)-4]
			currentSegmentBase, err = strconv.ParseUint(numStr, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("critical: failed to parse last segment filename %s: %w", fileName, err)
			}
		}
		recovery, err = recoverActiveSegment(lastFile, currentSegmentBase)
		if err != nil {
			return nil, fmt.Errorf("recover active segment %s: %w", lastFile, err)
		}
	}

	filePath := tempDh.GetSegmentPath(currentSegmentBase)
	// #nosec G304 -- filePath is generated by DiskHandler beneath its configured topic-partition root.
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		recovery.nextOffset = currentSegmentBase
	}
	normalizedCleanupPolicy, ok := config.NormalizeCleanupPolicy(cleanupPolicy)
	if !ok {
		normalizedCleanupPolicy = config.CleanupPolicyDelete
	}
	if internalMetadata {
		normalizedCleanupPolicy = config.CleanupPolicyCompact
		initialRetention = retentionLimits{}
	}
	minCleanableDirtyRatio := cfg.MinCleanableDirtyRatio
	if minCleanableDirtyRatio <= 0 || minCleanableDirtyRatio >= 1 {
		minCleanableDirtyRatio = 0.5
	}
	indexCapacity := uint64(cfg.IndexSize)
	if pendingBootstrap != nil {
		// The pending descriptor authenticates the moved tail index on every
		// replay. Preserve that geometry until completion, even if configuration
		// changed; a later ordinary reopen applies the new configured capacity.
		indexID := "tail-index"
		if pendingBootstrap.Metadata.StartOffset == pendingBootstrap.Metadata.EndOffset {
			indexID = "range-index"
		}
		for _, f := range pendingBootstrap.Files {
			if f.ID == indexID {
				indexCapacity = uint64(f.Size) // #nosec G115 -- recoverPendingBootstrap validated all replacement sizes as nonnegative and structurally bounded.
				break
			}
		}
	}

	dh := &DiskHandler{
		retentionClockAnchor: time.Now(),
		retentionTimeEnabled: cfg.RetentionTimeEnabled,
		storageLock:          storageLock,
		BaseName:             base,
		SegmentSize:          uint64(cfg.SegmentSize),
		IndexSize:            indexCapacity,
		CurrentSegment:       currentSegmentBase,
		segments:             make([]uint64, 0),
		CurrentOffset:        recovery.validBytes,
		AbsoluteOffset:       recovery.nextOffset,
		FlushedOffset:        recovery.nextOffset,
		writtenTail:          recovery.nextOffset,
		topicName:            topicName,
		partitionID:          partitionID,

		indexInterval: safeIntToUint64(cfg.IndexIntervalBytes),

		writeCh:        make(chan types.DiskMessage, cfg.ChannelBufferSize),
		done:           make(chan struct{}),
		flushSignal:    make(chan flushRequest, 1),
		batchSize:      cfg.DiskFlushBatchSize,
		linger:         time.Duration(cfg.LingerMS) * time.Millisecond,
		writeTimeout:   time.Duration(cfg.DiskWriteTimeoutMS) * time.Millisecond,
		syncIntervalMS: cfg.DiskFlushIntervalMS,

		segmentRollTime:        time.Duration(cfg.SegmentRollTimeMS) * time.Millisecond,
		segmentCreatedAt:       time.Now(),
		retentionDefaults:      retentionLimits{hours: cfg.RetentionHours, bytes: cfg.RetentionBytes},
		retentionPolicy:        initialRetention,
		retentionConfigured:    true,
		cleanupPolicy:          normalizedCleanupPolicy,
		minCleanableDirtyRatio: minCleanableDirtyRatio,
		distributed:            cfg.EnabledDistribution,
		internalMetadata:       internalMetadata,
		compactedSegments:      compactedSegments,
		segmentReaders:         newSegmentReaderCache(defaultSegmentReaderCacheEntries),
		headroom:               newDiskHeadroomGuard(cfg.LogDir, cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent),
		bootstrapLimits:        bootstrapLimits,
		file:                   file,
		writer:                 bufio.NewWriter(file),
	}
	if recovery.modTime != 0 {
		dh.segmentCreatedAt = time.Unix(0, recovery.modTime)
	}
	dh.bootstrapPending.Store(pendingBootstrap != nil)
	dh.bootstrapInstalled.Store(pendingBootstrap != nil)

	if err := dh.openIndexFiles(); err != nil {
		_ = dh.closeIndexFiles()
		_ = file.Close()
		return nil, err
	}
	// The segment and index may have been created by this open, or by an earlier
	// process that crashed before syncing their directory entries. Sync both the
	// topic directory and its parent before exposing the handler to any ACK path.
	// Repeating this on reopen also repairs files created by pre-fix versions.
	if err := syncAuthoritativeDirectory(filepath.Dir(base)); err != nil {
		_ = dh.closeIndexFiles()
		_ = file.Close()
		return nil, fmt.Errorf("sync partition files directory: %w", err)
	}
	if err := syncAuthoritativeDirectory(filepath.Dir(filepath.Dir(base))); err != nil {
		_ = dh.closeIndexFiles()
		_ = file.Close()
		return nil, fmt.Errorf("sync topic directory entry: %w", err)
	}

	for _, f := range files {
		fileName := filepath.Base(f)
		if strings.HasPrefix(fileName, prefix) {
			numStr := fileName[len(prefix) : len(fileName)-4]
			segBase, err := strconv.ParseUint(numStr, 10, 64)
			if err != nil {
				util.Error("skipping invalid segment file %s: %v", fileName, err)
				continue
			}
			dh.segments = append(dh.segments, segBase)
		}
	}

	if len(dh.segments) == 0 {
		dh.segments = append(dh.segments, currentSegmentBase)
	}
	sort.Slice(dh.segments, func(i, j int) bool { return dh.segments[i] < dh.segments[j] })
	// Leave lineage uninitialized: only an explicit proof request may rebuild
	// it from retained records. Startup never trusts or hashes an old sidecar.

	dh.lineageRequests = make(chan struct{}, 1)
	dh.shutdown.Add(3)
	go func() {
		defer dh.shutdown.Done()
		dh.lineageLoop()
	}()
	go func() {
		defer dh.shutdown.Done()
		dh.flushLoop()
	}()

	go func() {
		defer dh.shutdown.Done()
		dh.syncLoop()
	}()

	dh.shutdown.Add(1)
	go func() {
		defer dh.shutdown.Done()
		dh.retentionLoop(cfg)
	}()

	initialized = true
	return dh, nil
}

func (d *DiskHandler) AppendMessageSync(topic string, partition int, msg *types.Message) (uint64, error) {
	if partition < 0 || partition > math.MaxInt32 {
		return 0, fmt.Errorf("partition out of int32 range: %d", partition)
	}
	if err := d.ensureWriteHeadroom(0); err != nil {
		return 0, err
	}
	if err := d.writeAvailabilityError(); err != nil {
		return 0, err
	}
	d.appendMu.Lock()
	defer d.appendMu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return 0, err
	}
	offset := atomic.LoadUint64(&d.AbsoluteOffset)
	msg.Offset = offset
	diskMsg := diskMessageFromMessage(topic, int32(partition), *msg)
	if err := validateDiskMessageSize(diskMsg); err != nil {
		return 0, err
	}
	select {
	case <-d.done:
		return 0, fmt.Errorf("disk handler is shutting down")
	case d.writeCh <- diskMsg:
	}
	d.Flush()
	select {
	case <-d.done:
		return 0, fmt.Errorf("disk handler is shutting down")
	default:
	}
	if err := d.writeAvailabilityError(); err != nil {
		return 0, err
	}
	if err := d.transientWriteError(); err != nil {
		return 0, err
	}
	atomic.StoreUint64(&d.AbsoluteOffset, offset+1)
	return offset, nil
}

func diskMessageFromMessage(topic string, partition int32, msg types.Message) types.DiskMessage {
	return types.DiskMessage{
		Topic:       topic,
		Partition:   partition,
		Offset:      msg.Offset,
		ProducerID:  msg.ProducerID,
		SeqNum:      msg.SeqNum,
		Epoch:       msg.Epoch,
		LeaderEpoch: msg.LeaderEpoch, AppendTimeMS: msg.AppendTimeMS,
		Payload:                      msg.Payload,
		Key:                          msg.Key,
		EventType:                    msg.EventType,
		SchemaVersion:                msg.SchemaVersion,
		AggregateVersion:             msg.AggregateVersion,
		Metadata:                     msg.Metadata,
		EventID:                      msg.EventID,
		PayloadDigest:                msg.PayloadDigest,
		TransactionalID:              msg.TransactionalID,
		TransactionState:             msg.TransactionState,
		TransactionMarker:            msg.TransactionMarker,
		ControlBatchType:             msg.ControlBatchType,
		ControlBatchVersion:          msg.ControlBatchVersion,
		ControlBatchCoordinatorEpoch: msg.ControlBatchCoordinatorEpoch,
		ControlBatchKey:              msg.ControlBatchKey,
		ControlBatchValue:            msg.ControlBatchValue,
	}
}

// AppendMessageWithOffset writes a message with a pre-assigned offset (for follower replication).
// Unlike AppendMessage/AppendMessageSync, it does NOT allocate a new offset.
func (d *DiskHandler) AppendMessageWithOffset(topic string, partition int, msg *types.Message) error {
	d.appendMu.Lock()
	defer d.appendMu.Unlock()
	if err := d.WriteDirect(topic, partition, *msg); err != nil {
		return fmt.Errorf("WriteDirect failed: %w", err)
	}
	for {
		current := atomic.LoadUint64(&d.AbsoluteOffset)
		newOffset := msg.Offset + 1
		if newOffset <= current {
			break
		}
		if atomic.CompareAndSwapUint64(&d.AbsoluteOffset, current, newOffset) {
			break
		}
	}
	return nil
}

// AppendMessage sends a message to the internal write channel for asynchronous disk persistence.
func (d *DiskHandler) AppendMessage(topic string, partition int, msg *types.Message) (uint64, error) {
	if partition < 0 || partition > math.MaxInt32 {
		return 0, fmt.Errorf("partition out of int32 range: %d", partition)
	}
	if err := d.ensureWriteHeadroom(0); err != nil {
		return 0, err
	}
	if err := d.writeAvailabilityError(); err != nil {
		return 0, err
	}
	d.appendMu.Lock()
	defer d.appendMu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return 0, err
	}
	offset := atomic.LoadUint64(&d.AbsoluteOffset)

	msg.Offset = offset
	diskMsg := diskMessageFromMessage(topic, int32(partition), *msg)
	if err := validateDiskMessageSize(diskMsg); err != nil {
		return 0, err
	}

	if d.writeTimeout > 0 {
		timer := time.NewTimer(d.writeTimeout)
		defer timer.Stop()

		select {
		case <-d.done:
			util.Debug("done channel closed for %s", d.BaseName)
			return 0, fmt.Errorf("disk handler is shutting down")
		case d.writeCh <- diskMsg:
			atomic.StoreUint64(&d.AbsoluteOffset, offset+1)
			return diskMsg.Offset, nil
		case <-timer.C:
			util.Error("enqueue timed out after %s for topic %s", d.writeTimeout, topic)
			return 0, fmt.Errorf("enqueue timeout after %s", d.writeTimeout)
		}
	} else {
		select {
		case <-d.done:
			return 0, fmt.Errorf("disk handler is shutting down")
		case d.writeCh <- diskMsg:
			atomic.StoreUint64(&d.AbsoluteOffset, offset+1)
			return diskMsg.Offset, nil
		}
	}
}

// ReadMessages reads a batch of messages from the disk log, starting from the given offset.
func (dh *DiskHandler) ReadMessages(offset uint64, max int) ([]types.Message, error) {
	messages, _, err := dh.ReadMessagesBounded(offset, max, 0, true)
	return messages, err
}

// ReadMessagesBounded reads at most maxRecords while limiting the serialized
// storage bytes retained by the result. A first record larger than maxBytes is
// returned on its own so every valid record remains consumable.
func (dh *DiskHandler) ReadMessagesBounded(offset uint64, maxRecords, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	return dh.readMessagesBounded(offset, maxRecords, maxBytes, allowOversizedFirst, false)
}

// ReadMessagesForMaintenance preserves ordinary read semantics while avoiding
// retaining cold closed-segment pages solely for a background history scan.
func (dh *DiskHandler) ReadMessagesForMaintenance(offset uint64, maxRecords, maxBytes int, allowOversizedFirst bool) ([]types.Message, int, error) {
	return dh.readMessagesBounded(offset, maxRecords, maxBytes, allowOversizedFirst, true)
}

func (dh *DiskHandler) readMessagesBounded(offset uint64, maxRecords, maxBytes int, allowOversizedFirst, maintenance bool) ([]types.Message, int, error) {
	maintenance = maintenance && maintenanceCacheAdviceEnabled
	dh.replacementMu.RLock()
	defer dh.replacementMu.RUnlock()
	atomic.AddInt32(&dh.activeReaders, 1)
	defer atomic.AddInt32(&dh.activeReaders, -1)

	if maxRecords <= 0 {
		return nil, 0, nil
	}
	_, targetSeg, err := dh.findSegmentForOffset(offset)
	if err != nil {
		util.Error("Segment not found for offset %d", offset)
		return nil, 0, err
	}

	position, err := dh.findOffsetPosition(offset, targetSeg)
	if err != nil {
		util.Error("Position not found for offset %d", offset)
		return nil, 0, err
	}

	dh.mu.Lock()
	currentSegment := dh.CurrentSegment
	readableSegments := make([]uint64, len(dh.segments))
	copy(readableSegments, dh.segments)
	if len(readableSegments) == 0 || readableSegments[len(readableSegments)-1] != currentSegment {
		readableSegments = append(readableSegments, currentSegment)
	}
	dh.mu.Unlock()

	var messages []types.Message
	decodedBytes := 0
	startReading := false

	for _, segBase := range readableSegments {
		if !startReading {
			if segBase == targetSeg {
				startReading = true
			} else {
				continue
			}
		}

		currentFile := dh.GetSegmentPath(segBase)
		fi, err := os.Stat(currentFile)
		if err != nil {
			return nil, decodedBytes, fmt.Errorf("stat segment %d: %w", segBase, err)
		}

		actualSize := fi.Size()
		if actualSize <= 0 {
			util.Debug("Segment %d is currently empty, skipping", segBase)
			continue
		}

		var lease segmentReadLease
		if maintenance && segBase != currentSegment {
			lease, err = openMaintenanceSegment(currentFile, actualSize, dh.segmentReaders, segBase)
		} else if segBase == currentSegment {
			// mmap.ReaderAt captures the file length at open time. Never cache the
			// active segment because an append would leave the mapping stale.
			reader, openErr := mmap.Open(currentFile)
			if openErr != nil {
				return nil, decodedBytes, fmt.Errorf("open segment %d: %w", segBase, openErr)
			}
			lease = &segmentReaderLease{reader: reader}
		} else {
			lease, err = dh.segmentReaders.acquire(segBase, currentFile)
		}
		if err != nil {
			return nil, decodedBytes, fmt.Errorf("open segment %d: %w", segBase, err)
		}
		reader := lease.Reader()

		remaining := maxRecords - len(messages)
		remainingBytes := 0
		if maxBytes > 0 {
			remainingBytes = maxBytes - decodedBytes
			if remainingBytes <= 0 && len(messages) > 0 {
				_ = lease.Close()
				break
			}
		}
		readPos := uint64(0)
		if segBase == targetSeg {
			readPos = position
		}

		activeSegment := segBase == currentSegment
		allowOffsetGaps := !activeSegment && dh.segmentAllowsOffsetGaps(segBase, actualSize)
		allowOversized := allowOversizedFirst && len(messages) == 0
		batch, batchBytes, hitByteLimit, readErr := dh.readMessagesFromPositionBounded(reader, readPos, remaining, remainingBytes, allowOversized, offset, segBase, activeSegment, allowOffsetGaps)
		if readErr != nil {
			_ = lease.Close()
			return nil, decodedBytes, fmt.Errorf("read segment %d: %w", segBase, readErr)
		}
		if activeSegment && !hitByteLimit && len(batch) == 0 && actualSize > 0 && uint64(actualSize) > readPos+4 {
			if err := lease.Close(); err != nil {
				util.Debug("error closing reader: %v", err)
			}

			reader, reErr := mmap.Open(currentFile)
			if reErr != nil {
				return nil, decodedBytes, fmt.Errorf("reopen segment %d: %w", segBase, reErr)
			}
			lease = &segmentReaderLease{reader: reader}

			batch, batchBytes, hitByteLimit, readErr = dh.readMessagesFromPositionBounded(reader, readPos, remaining, remainingBytes, allowOversized, offset, segBase, activeSegment, allowOffsetGaps)
			if readErr != nil {
				_ = lease.Close()
				return nil, decodedBytes, fmt.Errorf("reread segment %d: %w", segBase, readErr)
			}
		}

		messages = append(messages, batch...)
		decodedBytes += batchBytes
		if err := lease.Close(); err != nil {
			util.Debug("error closing reader: %v", err)
		}

		if hitByteLimit || len(messages) >= maxRecords || (maxBytes > 0 && decodedBytes >= maxBytes) {
			break
		}
		if len(messages) > 0 {
			offset = messages[len(messages)-1].Offset + 1
		}
	}

	if len(messages) > 0 {
		first := messages[0].Offset
		last := messages[len(messages)-1].Offset
		util.Debug("Success: From=%d To=%d (Count=%d, Range: [%d-%d])", first, last, len(messages), messages[0].Offset, messages[len(messages)-1].Offset)
	}
	return messages, decodedBytes, nil
}

func (dh *DiskHandler) readMessagesFromPositionBounded(reader segmentReadAt, position uint64, max, maxBytes int, allowOversizedFirst bool, targetOffset, segmentBase uint64, allowPartialTail, allowOffsetGaps bool) ([]types.Message, int, bool, error) {
	var readBytes, frames int64
	if dh.internalMetadata {
		defer func() {
			// Actual storage ReadAt return counts, including rejected headers,
			// partial failures and retries. This is logical frame I/O, not
			// physical device I/O and not merely visible key/payload bytes.
			metrics.RecordRecoveryBytes(metrics.RecoveryConsumerFrames, metrics.RecoveryReadBytes, readBytes)
			metrics.RecordRecoveryBytes(metrics.RecoveryConsumerFrames, metrics.RecoveryDecodedFrames, frames)
		}()
	}
	if position > math.MaxInt {
		return nil, 0, false, fmt.Errorf("read position %d exceeds int range", position)
	}
	capacity := max
	if maxBytes > 0 && capacity > maxBytes/64+1 {
		capacity = maxBytes/64 + 1
	}
	if capacity > 1024 {
		capacity = 1024
	}
	messages := make([]types.Message, 0, capacity)
	decodedBytes := 0
	pos := int(position)
	var lenBuf [4]byte
	var dataBuf []byte
	var previousOffset uint64
	havePreviousOffset := false

	for len(messages) < max && pos+4 <= reader.Len() {
		n, readErr := reader.ReadAt(lenBuf[:], int64(pos))
		readBytes += int64(n)
		if readErr != nil {
			return nil, decodedBytes, false, fmt.Errorf("read length at byte %d: %w", pos, readErr)
		}

		msgLen := binary.BigEndian.Uint32(lenBuf[:])
		if msgLen == 0 || msgLen > MaxMessageSize {
			return nil, decodedBytes, false, fmt.Errorf("corrupt message length %d at byte %d", msgLen, pos)
		}

		if pos+4+int(msgLen) > reader.Len() {
			if allowPartialTail {
				return messages, decodedBytes, false, nil
			}
			return nil, decodedBytes, false, fmt.Errorf("truncated message at byte %d: expected %d payload bytes", pos, msgLen)
		}
		if maxBytes > 0 && (!allowOversizedFirst || len(messages) > 0) && int64(decodedBytes)+int64(msgLen) > int64(maxBytes) {
			return messages, decodedBytes, true, nil
		}

		if cap(dataBuf) < int(msgLen) {
			dataBuf = make([]byte, msgLen)
		} else {
			dataBuf = dataBuf[:msgLen]
		}
		n, readErr = reader.ReadAt(dataBuf, int64(pos+4))
		readBytes += int64(n)
		if readErr != nil {
			return nil, decodedBytes, false, fmt.Errorf("read payload at byte %d: %w", pos, readErr)
		}

		diskMsg, err := util.DeserializeDiskMessage(dataBuf)
		if err != nil {
			return nil, decodedBytes, false, fmt.Errorf("decode message at byte %d: %w", pos, err)
		}
		frames++
		if !havePreviousOffset && pos == 0 && !allowOffsetGaps && diskMsg.Offset != segmentBase {
			return nil, decodedBytes, false, fmt.Errorf("unexpected first offset at byte %d: got %d for segment base %d", pos, diskMsg.Offset, segmentBase)
		}
		if havePreviousOffset && diskMsg.Offset <= previousOffset {
			return nil, decodedBytes, false, fmt.Errorf("non-increasing offset at byte %d: got %d after %d", pos, diskMsg.Offset, previousOffset)
		}
		if havePreviousOffset && !allowOffsetGaps && diskMsg.Offset != previousOffset+1 {
			return nil, decodedBytes, false, fmt.Errorf("non-contiguous offset at byte %d: got %d after %d", pos, diskMsg.Offset, previousOffset)
		}
		previousOffset = diskMsg.Offset
		havePreviousOffset = true

		if diskMsg.Offset < targetOffset {
			pos += 4 + int(msgLen)
			continue
		}

		messages = append(messages, types.Message{
			Offset:      diskMsg.Offset,
			Payload:     diskMsg.Payload,
			ProducerID:  diskMsg.ProducerID,
			SeqNum:      diskMsg.SeqNum,
			Epoch:       diskMsg.Epoch,
			LeaderEpoch: diskMsg.LeaderEpoch, AppendTimeMS: diskMsg.AppendTimeMS,
			Key:                          diskMsg.Key,
			EventType:                    diskMsg.EventType,
			SchemaVersion:                diskMsg.SchemaVersion,
			AggregateVersion:             diskMsg.AggregateVersion,
			Metadata:                     diskMsg.Metadata,
			EventID:                      diskMsg.EventID,
			PayloadDigest:                diskMsg.PayloadDigest,
			TransactionalID:              diskMsg.TransactionalID,
			TransactionState:             diskMsg.TransactionState,
			TransactionMarker:            diskMsg.TransactionMarker,
			ControlBatchType:             diskMsg.ControlBatchType,
			ControlBatchVersion:          diskMsg.ControlBatchVersion,
			ControlBatchCoordinatorEpoch: diskMsg.ControlBatchCoordinatorEpoch,
			ControlBatchKey:              diskMsg.ControlBatchKey,
			ControlBatchValue:            diskMsg.ControlBatchValue,
		})
		decodedBytes += int(msgLen)
		pos += 4 + int(msgLen)
	}
	if len(messages) < max && pos < reader.Len() {
		if allowPartialTail {
			return messages, decodedBytes, false, nil
		}
		return nil, decodedBytes, false, fmt.Errorf("truncated record length at byte %d", pos)
	}
	return messages, decodedBytes, false, nil
}

func (d *DiskHandler) countMessagesInSegment() (int, error) {
	return d.countMessagesInSegmentID(d.CurrentSegment)
}

func safeIntToUint64(v int) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (d *DiskHandler) countMessagesInSegmentID(segmentID uint64) (int, error) {
	filePath := d.GetSegmentPath(segmentID)
	reader, err := mmap.Open(filePath)
	if err != nil {
		return 0, fmt.Errorf("mmap open failed: %w", err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			util.Error("failed to close: %v", err)
		}
	}()

	count := 0
	pos := 0
	for pos < reader.Len() {
		if pos+4 > reader.Len() {
			break
		}

		lenBytes := make([]byte, 4)
		_, err := reader.ReadAt(lenBytes, int64(pos))
		if err != nil {
			break
		}

		msgLen := binary.BigEndian.Uint32(lenBytes)
		if msgLen == 0 || msgLen > MaxMessageSize {
			util.Error("Corrupted data: invalid msgLen %d at pos %d", msgLen, pos)
			break
		}

		if pos+4+int(msgLen) > reader.Len() {
			break
		}
		pos += 4 + int(msgLen)
		count++
	}
	return count, nil
}
