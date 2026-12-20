package disk

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cursus-io/cursus/internal/faultpoint"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

type flushRequest struct {
	done            chan struct{}
	committedOffset uint64
}

type committedDataSync struct {
	file     *os.File
	revision uint64
	end      uint64
}

// flushLoop continuously processes write batches and handles segment rotation.
func (d *DiskHandler) flushLoop() {
	batch := make([]types.DiskMessage, 0, d.batchSize)
	ticker := time.NewTicker(d.linger)
	defer ticker.Stop()

	var segmentTicker *time.Ticker
	if d.segmentRollTime > 0 {
		segmentTicker = time.NewTicker(d.segmentRollTime)
		defer segmentTicker.Stop()
	}

	for {
		select {
		case msg, ok := <-d.writeCh:
			if !ok {
				d.drainAndShutdown(batch)
				return
			}

			batch = append(batch, msg)
			if len(batch) >= d.batchSize {
				util.Debug("Batch size threshold reached, flushing %d messages", len(batch))
				if err := d.WriteBatch(batch); err != nil {
					util.Error("WriteBatch failed: %v", d.markWriteUnavailable(fmt.Errorf("async batch write: %w", err)))
				}
				batch = batch[:0]
			}
		case request := <-d.flushSignal:
			draining := true
			for draining {
				select {
				case msg, ok := <-d.writeCh:
					if !ok {
						draining = false
					} else {
						batch = append(batch, msg)
					}
				default:
					draining = false
				}
			}
			if len(batch) > 0 {
				if err := d.WriteBatch(batch); err != nil {
					util.Error("WriteBatch failed during flush: %v", d.markWriteUnavailable(fmt.Errorf("async batch flush: %w", err)))
				}
				batch = batch[:0]
			}
			// Check the proof after draining queued writes. A newer dirty
			// suffix still needs the ordinary flush.
			alreadySynced := false
			// Proof reuse is an optimization. Never wait on an additional
			// metadata lock for it; the ordinary data barrier remains safe
			// when either proof lock is busy.
			if request.committedOffset != 0 && d.mu.TryLock() {
				ioLocked := d.ioMu.TryLock()
				if ioLocked {
					alreadySynced = d.currentDataSyncCoversTailLocked() && d.syncedBatch.end >= request.committedOffset
				}
				d.mu.Unlock()
				if !ioLocked {
					d.ioMu.Lock()
				}
			} else {
				d.ioMu.Lock()
			}
			if d.writer != nil {
				if err := d.writer.Flush(); err != nil {
					_ = d.markWriteUnavailable(fmt.Errorf("flush on request: %w", err))
					alreadySynced = false
				}
			}
			if d.file != nil && !alreadySynced {
				var syncErr error
				if end := atomic.LoadUint64(&d.FlushedOffset); end > 0 {
					syncErr = faultpoint.FailOffset("disk-sync", d.topicName, d.partitionID, end-1, syscall.EIO)
				}
				if syncErr == nil {
					syncErr = d.syncFile(d.file)
				}
				if err := syncErr; err != nil {
					_ = d.markWriteUnavailable(fmt.Errorf("sync on request: %w", err))
				}
			}
			d.ioMu.Unlock()
			close(request.done)
		case <-ticker.C:
			if len(batch) > 0 {
				util.Debug("Flushing %d messages on timer", len(batch))
				if err := d.WriteBatch(batch); err != nil {
					util.Error("WriteBatch failed: %v", d.markWriteUnavailable(fmt.Errorf("async timer batch write: %w", err)))
				}
				batch = batch[:0]
			}
		case <-d.getSegmentTickerChan(segmentTicker):
			d.mu.Lock()
			d.ioMu.Lock()
			if d.writeAvailabilityError() == nil && time.Since(d.segmentCreatedAt) >= d.segmentRollTime {
				if err := d.rotateSegment(atomic.LoadUint64(&d.FlushedOffset)); err != nil {
					util.Error("time-based segment rotation failed: %v", err)
				}
			}
			d.ioMu.Unlock()
			d.mu.Unlock()

		case <-d.done:
			d.drainAndShutdown(batch)
			return
		}
	}
}

func (d *DiskHandler) syncLoop() {
	ticker := time.NewTicker(time.Duration(d.syncIntervalMS) * time.Millisecond)
	defer ticker.Stop()

	var syncedIndex periodicIndexSync
	for {
		select {
		case <-ticker.C:
			d.mu.Lock()
			if d.bootstrapPending.Load() {
				syncedIndex = periodicIndexSync{}
				d.mu.Unlock()
				continue
			}
			d.ioMu.Lock()
			syncSuccess := false

			if d.file != nil {
				if err := d.syncCurrentDataLocked(); err == nil {
					syncSuccess = true
				} else {
					util.Error("failed to sync data file: %v", err)
					_ = d.markWriteUnavailable(fmt.Errorf("periodic data sync: %w", err))
					syncSuccess = false
				}
			}

			if err := d.syncCurrentIndexLocked(&syncedIndex, (*os.File).Sync); err != nil {
				util.Error("failed to sync index file: %v", err)
				_ = d.markWriteUnavailable(fmt.Errorf("periodic index sync: %w", err))
				syncSuccess = false
			}

			currentOffset := atomic.LoadUint64(&d.AbsoluteOffset)
			// Background lineage never initializes a missing or suppressed
			// proof. Preserve notification and verification of existing ones.
			updateLineage := d.lineage != nil && !d.lineageAutoSuppressed
			d.ioMu.Unlock()
			d.mu.Unlock()

			if syncSuccess {
				d.notifySync(currentOffset)
				if updateLineage {
					d.requestLineageUpdate()
				}
			}
		case <-d.done:
			return
		}
	}
}

// WriteBatch writes a batch of messages into the current segment file.
func (d *DiskHandler) WriteBatch(batch []types.DiskMessage) error {
	return d.writeBatch(batch, false)
}

// WriteBatchSync writes a batch and waits for one filesystem sync boundary.
// It is used for acknowledged leader and follower replication so a large batch
// remains durable without issuing one fsync per message.
func (d *DiskHandler) WriteBatchSync(batch []types.DiskMessage) error {
	return d.writeBatch(batch, true)
}

// writeBatch writes an ordered batch and optionally synchronizes it before reporting completion.
func (d *DiskHandler) writeBatch(batch []types.DiskMessage, syncData bool) error {
	if len(batch) == 0 {
		return nil
	}
	if err := d.writeAvailabilityError(); err != nil {
		return err
	}

	interval := d.indexInterval
	if interval == 0 {
		interval = 4096 // default interval (4KB)
	}

	// Serialize outside of lock to reduce lock hold time
	serializedMsgs := make([][]byte, len(batch))
	totalSize := 0
	for i, msg := range batch {
		serialized, err := util.SerializeDiskMessage(msg)
		if err != nil {
			return fmt.Errorf("serialize failed at index %d: %w", i, err)
		}
		if err := validateSerializedDiskMessageSize(serialized); err != nil {
			return fmt.Errorf("message at index %d: %w", i, err)
		}
		if _, ok := util.SafeIntToUint32(len(serialized)); !ok {
			return fmt.Errorf("message too large at index %d: %d bytes", i, len(serialized))
		}
		serializedMsgs[i] = serialized
		totalSize += 4 + len(serialized)
	}
	maxIndexEntries := (uint64(totalSize) / interval) + 1
	requiredBytes := uint64(totalSize) + maxIndexEntries*uint64(types.IndexEntrySize)
	if err := d.ensureWriteHeadroom(requiredBytes); err != nil {
		return err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return err
	}
	d.ioMu.Lock()
	defer d.ioMu.Unlock()

	d.syncedBatch = committedDataSync{}
	for _, msg := range batch {
		if msg.Offset < d.writtenTail {
			if err := d.advanceContentGenerationLocked(); err != nil {
				return err
			}
			break
		}
	}

	if d.file == nil {
		if err := d.openSegment(); err != nil {
			return fmt.Errorf("open segment failed: %w", err)
		}
		if err := d.openIndexFiles(); err != nil {
			return err
		}
	}

	const entrySize = uint64(types.IndexEntrySize)
	willExceedData := d.CurrentOffset+uint64(totalSize) > d.SegmentSize

	requiredIndexSpace := maxIndexEntries * entrySize
	willExceedIndex := d.indexBytesWritten+requiredIndexSpace > d.IndexSize

	if willExceedData || willExceedIndex {
		util.Debug("Rolling segment: DataExceed=%v, IndexExceed=%v, CurrentIdxBytes=%d", willExceedData, willExceedIndex, d.indexBytesWritten)
		if err := d.rotateSegment(batch[0].Offset); err != nil {
			return err
		}
	}

	accumulatedLen := uint64(0)
	var lenBuf [4]byte
	for i, serialized := range serializedMsgs {
		msgPosition := d.CurrentOffset + accumulatedLen
		msg := batch[i]

		if msgPosition-d.lastIndexPosition >= interval {
			if d.indexWriter != nil {
				entry := types.IndexEntry{
					Offset:   msg.Offset,
					Position: msgPosition,
				}

				if err := binary.Write(d.indexWriter, binary.BigEndian, entry); err != nil {
					return d.markWriteUnavailable(fmt.Errorf("failed to write index entry for offset %d: %w", msg.Offset, err))
				}

				d.indexBytesWritten += entrySize
				d.lastIndexPosition = msgPosition
			}
		}

		sLen, _ := util.SafeIntToUint32(len(serialized)) // validated in pre-loop
		binary.BigEndian.PutUint32(lenBuf[:], sLen)
		if err := faultpoint.FailOffset("disk-append", msg.Topic, int(msg.Partition), msg.Offset, syscall.ENOSPC); err != nil {
			return d.markWriteUnavailable(err)
		}
		if _, err := d.writer.Write(lenBuf[:]); err != nil {
			return d.markWriteUnavailable(fmt.Errorf("write length failed: %w", err))
		}
		if _, err := d.writer.Write(serialized); err != nil {
			return d.markWriteUnavailable(fmt.Errorf("write payload failed: %w", err))
		}
		accumulatedLen += uint64(4 + len(serialized))
	}

	if err := d.writer.Flush(); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("flush failed after batch: %w", err))
	}

	if d.indexWriter != nil {
		if err := d.indexWriter.Flush(); err != nil {
			return d.markWriteUnavailable(fmt.Errorf("flush index writer failed: %w", err))
		}
	}
	if syncData {
		for _, msg := range batch {
			if err := faultpoint.FailOffset("disk-sync", msg.Topic, int(msg.Partition), msg.Offset, syscall.EIO); err != nil {
				return d.markWriteUnavailable(err)
			}
		}
		if err := d.syncFile(d.file); err != nil {
			return d.markWriteUnavailable(fmt.Errorf("sync disk batch: %w", err))
		}
	}

	d.CurrentOffset += uint64(totalSize)
	lastOffset := batch[len(batch)-1].Offset

	newAbsOffset := lastOffset + 1
	for {
		currentAbs := atomic.LoadUint64(&d.AbsoluteOffset)
		if newAbsOffset <= currentAbs {
			break
		}
		if atomic.CompareAndSwapUint64(&d.AbsoluteOffset, currentAbs, newAbsOffset) {
			break
		}
	}

	// Update flushed offset so readers know data is on disk
	atomic.StoreUint64(&d.FlushedOffset, newAbsOffset)
	for _, msg := range batch {
		if msg.Offset >= d.writtenTail {
			d.writtenTail = msg.Offset + 1
		}
	}
	if syncData && newAbsOffset == d.writtenTail {
		d.syncedBatch = committedDataSync{file: d.file, revision: d.contentRevision, end: newAbsOffset}
	}
	if d.lineage != nil && batch[0].Offset < d.lineage.tail.EndOffset {
		d.lineage = nil
	}

	return nil
}

// WriteDirect writes a single message immediately without batching.
func (d *DiskHandler) WriteDirect(topic string, partition int, msg types.Message) error {
	if partition < 0 || partition > math.MaxInt32 {
		return fmt.Errorf("partition out of int32 range: %d", partition)
	}
	if err := d.writeAvailabilityError(); err != nil {
		return err
	}

	interval := d.indexInterval
	if interval == 0 {
		interval = 4096 // default interval (4KB)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return err
	}
	d.ioMu.Lock()
	defer d.ioMu.Unlock()

	diskMsg := types.DiskMessage{
		Topic:       topic,
		Partition:   int32(partition),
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

	serialized, err := util.SerializeDiskMessage(diskMsg)
	if err != nil {
		return fmt.Errorf("serialize failed: %w", err)
	}
	if err := validateSerializedDiskMessageSize(serialized); err != nil {
		return err
	}

	serLen, ok := util.SafeIntToUint32(len(serialized))
	if !ok {
		return fmt.Errorf("message too large: %d bytes", len(serialized))
	}

	totalLen := uint64(4 + len(serialized))
	if err := d.ensureWriteHeadroom(totalLen + uint64(types.IndexEntrySize)); err != nil {
		return err
	}
	d.syncedBatch = committedDataSync{}
	if msg.Offset < d.writtenTail {
		if err := d.advanceContentGenerationLocked(); err != nil {
			return err
		}
	}
	const entrySize = uint64(types.IndexEntrySize)
	msgPosition := d.CurrentOffset

	willWriteIndex := msgPosition-d.lastIndexPosition >= interval
	willExceedData := d.CurrentOffset+totalLen > d.SegmentSize
	willExceedIndex := willWriteIndex && (d.indexBytesWritten+entrySize > d.IndexSize)

	if willExceedData || willExceedIndex {
		util.Debug("rolling segment: data exceed=%v, index exceed=%v", willExceedData, willExceedIndex)
		if err := d.rotateSegment(msg.Offset); err != nil {
			return fmt.Errorf("rotateSegment failed: %w", err)
		}
		msgPosition = d.CurrentOffset
	}

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], serLen)

	if err := faultpoint.FailOffset("disk-append", topic, partition, msg.Offset, syscall.ENOSPC); err != nil {
		return d.markWriteUnavailable(err)
	}
	if _, err := d.writer.Write(lenBuf[:]); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("write record length: %w", err))
	}
	if _, err := d.writer.Write(serialized); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("write record payload: %w", err))
	}
	if err := d.writer.Flush(); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("flush failed: %w", err))
	}
	// WriteDirect backs acknowledged application writes, follower replication,
	// and consumer metadata. All must cross the filesystem sync boundary.
	if err := faultpoint.FailOffset("disk-sync", topic, partition, msg.Offset, syscall.EIO); err != nil {
		return d.markWriteUnavailable(err)
	}
	if err := d.syncFile(d.file); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("sync disk log: %w", err))
	}

	d.CurrentOffset += totalLen
	newAbsOffset := msg.Offset + 1
	if msg.Offset >= atomic.LoadUint64(&d.AbsoluteOffset) {
		atomic.StoreUint64(&d.AbsoluteOffset, newAbsOffset)
	}
	atomic.StoreUint64(&d.FlushedOffset, newAbsOffset)
	if newAbsOffset > d.writtenTail {
		d.writtenTail = newAbsOffset
	}

	if msgPosition-d.lastIndexPosition >= interval {
		indexEntry := types.IndexEntry{
			Offset:   msg.Offset,
			Position: msgPosition,
		}
		if d.indexWriter != nil {
			if err := binary.Write(d.indexWriter, binary.BigEndian, indexEntry); err != nil {
				return d.markWriteUnavailable(fmt.Errorf("failed to write index entry for offset %d: %w", msg.Offset, err))
			}
			if err := d.indexWriter.Flush(); err != nil {
				return d.markWriteUnavailable(fmt.Errorf("failed to flush index writer: %w", err))
			}
			if d.internalMetadata && d.indexFile != nil {
				if err := d.indexFile.Sync(); err != nil {
					return d.markWriteUnavailable(fmt.Errorf("sync internal metadata index: %w", err))
				}
			}
			d.lastIndexPosition = msgPosition
			d.indexBytesWritten += uint64(types.IndexEntrySize)
		}
	}
	// The direct write crossed the same data sync boundary as a synchronous
	// batch. Record its proof only after all required index work succeeded.
	if newAbsOffset == d.writtenTail {
		d.syncedBatch = committedDataSync{file: d.file, revision: d.contentRevision, end: newAbsOffset}
	}
	if d.lineage != nil && msg.Offset < d.lineage.tail.EndOffset {
		d.lineage = nil
	}
	return nil
}

// rotateSegment closes the current segment and opens a new one.
func (d *DiskHandler) rotateSegment(nextBaseOffset uint64) error {
	if nextBaseOffset <= d.CurrentSegment && d.CurrentOffset == 0 {
		return nil
	}
	// FlushedOffset may regress after a legacy overlap. A later timer roll at
	// that offset changes existing segment bounds rather than extending the log.
	if nextBaseOffset < d.writtenTail {
		if err := d.advanceContentGenerationLocked(); err != nil {
			return err
		}
	}

	var errs []error
	if d.writer != nil {
		if err := d.writer.Flush(); err != nil {
			util.Error("flush failed during rotation: %v", err)
			errs = append(errs, err)
		}
	}

	if d.file != nil {
		if err := d.syncFile(d.file); err != nil {
			util.Error("failed to sync disk file: %v", err)
			errs = append(errs, err)
		}
		if err := d.file.Close(); err != nil {
			util.Error("close failed during rotation: %v", err)
			errs = append(errs, err)
		}
		d.file = nil
	}

	d.indexMu.Lock()
	if d.indexWriter != nil {
		if err := d.indexWriter.Flush(); err != nil {
			util.Error("flush failed during rotation: %v", err)
			errs = append(errs, err)
		}
	}
	if err := d.closeIndexFiles(); err != nil {
		util.Error("close index files failed during rotation: %v", err)
		errs = append(errs, err)
	}
	d.indexMu.Unlock()

	if len(errs) > 0 {
		return d.markWriteUnavailable(fmt.Errorf("rotate segment: %w", errors.Join(errs...)))
	}

	d.CurrentSegment = nextBaseOffset
	d.CurrentOffset = 0
	d.lastIndexPosition = 0
	d.indexBytesWritten = 0
	d.segmentCreatedAt = time.Now()

	d.segments = append(d.segments, nextBaseOffset)

	if err := d.openSegment(); err != nil {
		util.Error("Failed to open new segment: %v", err)
		return d.markWriteUnavailable(fmt.Errorf("open new segment: %w", err))
	}
	if err := d.openIndexFiles(); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("open new segment index: %w", err))
	}
	// The new log and index names must be durable before a write to this segment
	// can be acknowledged. A failure is terminal because retrying with the files
	// already open could otherwise bypass this directory durability boundary.
	if err := syncAuthoritativeDirectory(filepath.Dir(d.BaseName)); err != nil {
		return d.markWriteUnavailable(fmt.Errorf("sync rotated segment directory: %w", err))
	}
	return nil
}

// RollSegmentAt closes the active segment at the current logical tail. It is
// primarily used by replica maintenance and tests that need a stable closed
// segment boundary.
func (d *DiskHandler) RollSegmentAt(nextBaseOffset uint64) error {
	d.maintenanceMu.Lock()
	defer d.maintenanceMu.Unlock()
	d.appendMu.Lock()
	defer d.appendMu.Unlock()
	if err := d.writeAvailabilityError(); err != nil {
		return err
	}
	if nextBaseOffset != atomic.LoadUint64(&d.AbsoluteOffset) {
		return fmt.Errorf("segment roll boundary %d does not match local tail %d", nextBaseOffset, atomic.LoadUint64(&d.AbsoluteOffset))
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.ioMu.Lock()
	defer d.ioMu.Unlock()
	if err := d.rotateSegment(nextBaseOffset); err != nil {
		return err
	}
	return nil
}

// openSegment opens or creates the current segment file for writing.
func (d *DiskHandler) openSegment() error {
	flags := os.O_CREATE | os.O_RDWR | os.O_APPEND
	filePath := d.GetSegmentPath(d.CurrentSegment)

	// #nosec G304 -- filePath is generated by DiskHandler beneath its configured topic-partition root.
	f, err := os.OpenFile(filePath, flags, 0o600)
	if err != nil {
		return err
	}
	d.file = f
	d.writer = bufio.NewWriter(f)
	return nil
}

// Flush forces all pending data to be written and synced to disk.
// It signals the flushLoop to drain the write channel, avoiding a race condition
// where both Flush and flushLoop read from writeCh concurrently.
func (d *DiskHandler) Flush() {
	d.flush(0)
}

// FlushCommittedData drains pending writes and synchronizes the data file
// unless a successful sync already covered the current log and committed offset.
func (d *DiskHandler) FlushCommittedData(hwm uint64) {
	d.flush(hwm)
}

func (d *DiskHandler) flush(hwm uint64) {
	done := make(chan struct{})
	select {
	case d.flushSignal <- flushRequest{done: done, committedOffset: hwm}:
		select {
		case <-done:
		case <-d.done:
		}
	case <-d.done:
		return
	}
}

// GetAbsoluteOffset returns the current absolute offset in a thread-safe manner
func (d *DiskHandler) GetAbsoluteOffset() uint64 {
	return atomic.LoadUint64(&d.AbsoluteOffset)
}

// GetFlushedOffset returns the offset up to which data has been written to disk
func (d *DiskHandler) GetFlushedOffset() uint64 {
	return atomic.LoadUint64(&d.FlushedOffset)
}

// GetCurrentSegment returns the current segment number in a thread-safe manner
func (d *DiskHandler) GetCurrentSegment() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.CurrentSegment
}

func (d *DiskHandler) drainAndShutdown(batch []types.DiskMessage) {
	var shutdownErr error
	for {
		stop := false
		select {
		case msg, ok := <-d.writeCh:
			if !ok {
				stop = true
			} else {
				batch = append(batch, msg)
			}
		default:
			stop = true
		}

		if len(batch) >= d.batchSize {
			if err := d.WriteBatch(batch); err != nil {
				util.Error("WriteBatch failed: %v", err)
				shutdownErr = errors.Join(shutdownErr, fmt.Errorf("drain write batch: %w", err))
			}
			batch = batch[:0]
		}

		if stop {
			break
		}
	}

	if len(batch) > 0 {
		if err := d.WriteBatch(batch); err != nil {
			util.Error("finalize WriteBatch failed: %v", err)
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("final drain write batch: %w", err))
		}
	}

	d.ioMu.Lock()
	defer d.ioMu.Unlock()

	if d.writer != nil {
		if err := d.writer.Flush(); err != nil {
			util.Error("writer flush failed: %v", err)
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("final data writer flush: %w", err))
		}
		d.writer = nil
	}

	if d.file != nil {
		if err := d.syncFile(d.file); err != nil {
			util.Error("file sync failed: %v", err)
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("final data file sync: %w", err))
		}
		if err := d.file.Close(); err != nil {
			util.Error("file close failed: %v", err)
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("final data file close: %w", err))
		}
		d.file = nil
	}

	if err := d.closeIndexFiles(); err != nil {
		util.Error("close index files failed during shutdown: %v", err)
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("final index cleanup: %w", err))
	}
	d.recordShutdownError(shutdownErr)
}

func (d *DiskHandler) getSegmentTickerChan(ticker *time.Ticker) <-chan time.Time {
	if ticker != nil {
		return ticker.C
	}
	return nil
}
