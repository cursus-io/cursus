package disk

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/types"
	"github.com/cursus-io/cursus/util"
)

const (
	historyDigestSuffix         = ".history"
	historyDigestMagic          = "cursus-consumer-history-digests-v1\n"
	historyDigestEntrySize      = 8 + sha256.Size
	historyDigestFileOverhead   = len(historyDigestMagic) + sha256.Size
	maxHistoryDigestEntries     = 1 << 18
	maxSmallHistoryMergeEntries = 1024
)

var ErrConsumerHistoryProofUnavailable = errors.New("consumer history proof unavailable")

// ConsumerHistoryGap carries the original record hash for one compacted offset.
type ConsumerHistoryGap struct {
	Offset uint64 `json:"offset"`
	Digest string `json:"digest"`
}

type historyDigest struct {
	offset uint64
	digest [sha256.Size]byte
}

func historyRecordDigest(message types.DiskMessage) ([sha256.Size]byte, error) {
	data, err := util.SerializeDiskMessage(message)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(data), nil
}

func historyDigestPath(logPath string, size int64) string {
	return compactionMarkerPath(logPath, size) + historyDigestSuffix
}

func encodeHistoryDigests(entries []historyDigest) []byte {
	data := make([]byte, 0, len(historyDigestMagic)+len(entries)*historyDigestEntrySize+sha256.Size)
	data = append(data, historyDigestMagic...)
	for _, entry := range entries {
		data = binary.BigEndian.AppendUint64(data, entry.offset)
		data = append(data, entry.digest[:]...)
	}
	checksum := sha256.Sum256(data)
	return append(data, checksum[:]...)
}

func writeHistoryDigests(path string, entries []historyDigest) error {
	return writeHistoryDigestFile(path, encodeHistoryDigests(entries))
}

func writeHistoryDigestFile(path string, data []byte) error {
	// #nosec G304 -- fixed staging path derived from the local compacted log.
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

func readHistoryDigests(path string) ([]historyDigest, error) {
	entries, _, err := readHistoryDigestsWithChecksum(path)
	return entries, err
}

func readHistoryDigestsWithChecksum(path string) ([]historyDigest, [sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	// #nosec G304 -- the companion evidence path is derived from a local log.
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, digest, ErrConsumerHistoryProofUnavailable
		}
		return nil, digest, err
	}
	defer func() { _ = file.Close() }()
	const max = len(historyDigestMagic) + maxHistoryDigestEntries*historyDigestEntrySize + sha256.Size
	data, err := io.ReadAll(io.LimitReader(file, int64(max)+1))
	if err != nil {
		return nil, digest, err
	}
	if len(data) < len(historyDigestMagic)+sha256.Size || len(data) > max ||
		string(data[:len(historyDigestMagic)]) != historyDigestMagic {
		return nil, digest, ErrConsumerHistoryProofUnavailable
	}
	body, checksum := data[:len(data)-sha256.Size], data[len(data)-sha256.Size:]
	digest = sha256.Sum256(body)
	if digest != [sha256.Size]byte(checksum) {
		return nil, digest, ErrConsumerHistoryProofUnavailable
	}
	body = body[len(historyDigestMagic):]
	if len(body) == 0 || len(body)%historyDigestEntrySize != 0 {
		return nil, digest, ErrConsumerHistoryProofUnavailable
	}
	entries := make([]historyDigest, 0, len(body)/historyDigestEntrySize)
	for len(body) != 0 {
		offset := binary.BigEndian.Uint64(body)
		if len(entries) != 0 && offset <= entries[len(entries)-1].offset {
			return nil, digest, ErrConsumerHistoryProofUnavailable
		}
		entries = append(entries, historyDigest{offset: offset, digest: [sha256.Size]byte(body[8:historyDigestEntrySize])})
		body = body[historyDigestEntrySize:]
	}
	return entries, digest, nil
}

// Missing legacy evidence has a distinct maintenance path. A present but
// damaged companion must never be replaced as though its prefix were empty.
func readOptionalHistoryDigests(path string) ([]historyDigest, error) {
	entries, err := readHistoryDigests(path)
	if errors.Is(err, ErrConsumerHistoryProofUnavailable) {
		if _, statErr := os.Stat(path); errors.Is(statErr, os.ErrNotExist) {
			return nil, nil
		}
	}
	return entries, err
}

// historyEvidenceMergeCandidate is an advisory, read-only size check. Do
// not repeatedly rewrite a large predecessor for a small adjacent gap. Keep
// small merges bounded so normal small logs still reclaim empty segments.
// A tail at or beyond base can be an interrupted merge and still requires
// exact checksum/suffix validation before the old boundary is deleted.
func historyEvidenceMergeCandidate(previous string, previousSize int64, empty string, base uint64) (bool, error) {
	suffix, err := os.Stat(historyDigestPath(empty, 0))
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	path := historyDigestPath(previous, previousSize)
	prefix, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	size := prefix.Size()
	const overhead = int64(historyDigestFileOverhead)
	const entrySize = int64(historyDigestEntrySize)
	const minimum = overhead + entrySize
	const maximum = overhead + maxHistoryDigestEntries*entrySize
	suffixSize := suffix.Size()
	if size <= overhead+maxSmallHistoryMergeEntries*entrySize || size <= suffixSize || size < minimum || size > maximum || (size-overhead)%entrySize != 0 ||
		suffixSize < minimum || suffixSize > maximum || (suffixSize-overhead)%entrySize != 0 {
		return true, nil
	}
	// #nosec G304 -- the companion evidence path is derived from a local log.
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = file.Close() }()
	var tail [8]byte
	if _, err := file.ReadAt(tail[:], size-sha256.Size-entrySize); err != nil {
		return false, err
	}
	return binary.BigEndian.Uint64(tail[:]) >= base, nil
}

// mergePrunedHistoryDigests extends the predecessor before its successor is
// removed. Entries beyond the predecessor's old logical end are ignored until
// deletion commits. The suffix check permits retry after an interrupted merge.
func mergePrunedHistoryDigests(previous string, previousSize int64, empty string, base uint64) (bool, error) {
	candidate, err := historyEvidenceMergeCandidate(previous, previousSize, empty, base)
	if err != nil || !candidate {
		return false, err
	}
	suffix, err := readOptionalHistoryDigests(historyDigestPath(empty, 0))
	if err != nil {
		return false, err
	}
	if len(suffix) == 0 {
		return true, nil // Legacy empty segment with no original evidence.
	}
	path := historyDigestPath(previous, previousSize)
	prefix, err := readOptionalHistoryDigests(path)
	if err != nil {
		return false, err
	}
	at := sort.Search(len(prefix), func(i int) bool { return prefix[i].offset >= base })
	if at != len(prefix) {
		return slices.Equal(prefix[at:], suffix), nil
	}
	if len(prefix) > maxSmallHistoryMergeEntries && len(prefix) > len(suffix) || len(suffix) > maxHistoryDigestEntries-len(prefix) || suffix[0].offset < base {
		return false, nil
	}
	temp := path + ".compacting"
	_ = os.Remove(temp)
	defer func() { _ = os.Remove(temp) }()
	if err := writeHistoryDigests(temp, append(prefix, suffix...)); err != nil {
		return false, err
	}
	if err := replaceCompactedFile(temp, path); err != nil {
		return false, err
	}
	return true, syncDirectory(filepath.Dir(path))
}

type historyGapReader struct {
	base     uint64
	entries  []historyDigest
	loaded   bool
	checksum [sha256.Size]byte
}

func (r *historyGapReader) read(logPath string, frame rawFrame, start, end uint64) ([]historyDigest, error) {
	if !frame.Marked {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	if !r.loaded || r.base != frame.Base {
		entries, checksum, err := readHistoryDigestsWithChecksum(historyDigestPath(logPath, frame.Size))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrConsumerHistoryProofUnavailable, err)
		}
		r.entries, r.base, r.loaded, r.checksum = entries, frame.Base, true, checksum
	}
	first := sort.Search(len(r.entries), func(i int) bool { return r.entries[i].offset >= start })
	count := end - start
	// #nosec G115 -- the slice length and indices are bounded by the sidecar limit.
	if count > uint64(len(r.entries)-first) {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	// #nosec G115 -- count is bounded by the remaining slice length above.
	entries := r.entries[first : first+int(count)]
	if entries[0].offset != start || entries[len(entries)-1].offset != end-1 {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	return entries, nil
}

func chainHistoryDigest(previous, record [sha256.Size]byte) [sha256.Size]byte {
	var entry [2 * sha256.Size]byte
	copy(entry[:sha256.Size], previous[:])
	copy(entry[sha256.Size:], record[:])
	return sha256.Sum256(entry[:])
}

// ConsumerHistoryPrefixDigest includes an original-record hash for every
// logical offset. Only a certified, size-bound companion file can account for
// missing offsets. Old segment marks still authorize the physical scan, but
// cannot authenticate the content of a missing record.
func (d *DiskHandler) ConsumerHistoryPrefixDigest(ctx context.Context, start, end uint64) (string, ContentGeneration, error) {
	return d.ConsumerHistoryPrefixDigestPaced(ctx, start, end, 0)
}

// ConsumerHistoryPrefixDigestPaced limits logical reads, including companion
// evidence, for background quorum certification. Existing recovery callers may
// request an unpaced scan. The wait happens outside storage locks.
func (d *DiskHandler) ConsumerHistoryPrefixDigestPaced(ctx context.Context, start, end uint64, bytesPerSecond uint64) (string, ContentGeneration, error) {
	if ctx == nil {
		return "", ContentGeneration{}, fmt.Errorf("consumer history proof requires context")
	}
	if d.topicName != config.ConsumerOffsetsTopicName {
		return "", ContentGeneration{}, ErrConsumerHistoryProofUnavailable
	}
	unlock, err := lockProofContext(ctx, &d.retainedPrefixMu)
	if err != nil {
		return "", ContentGeneration{}, err
	}
	defer unlock()
	started := time.Now()
	before := d.retainedPrefixWork.BytesRead + d.retainedPrefixWork.HistoryEvidenceBytes
	pace := func() error {
		if bytesPerSecond == 0 {
			return ctx.Err()
		}
		bytes := d.retainedPrefixWork.BytesRead + d.retainedPrefixWork.HistoryEvidenceBytes - before
		delay := time.Duration(float64(bytes)/float64(bytesPerSecond)*float64(time.Second)) - time.Since(started)
		if delay <= 0 {
			return ctx.Err()
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	generation, err := d.CaptureContentGenerationContext(ctx)
	if err != nil {
		return "", ContentGeneration{}, err
	}
	if d.historyEvidenceGeneration != generation {
		d.historyEvidenceGeneration = generation
		d.historyEvidenceFiles = nil
	}
	seed := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("cursus-consumer-history-prefix-v1\x00"), start))
	checkpoint, tail, err := d.retainedPrefixSnapshot(ctx, generation, start, end, true, false, &d.consumerHistoryPrefixes, seed)
	if err != nil {
		return "", ContentGeneration{}, err
	}
	if err := d.validateHistoryEvidenceLocked(ctx, pace); err != nil {
		return "", ContentGeneration{}, err
	}
	cursor, chain := checkpoint.cursor, checkpoint.chain
	save := func() error {
		checkpoint.cursor, checkpoint.chain = cursor, chain
		return d.commitRetainedPrefix(ctx, checkpoint, &d.consumerHistoryPrefixes)
	}
	finish := func() (string, ContentGeneration, error) {
		if err := save(); err != nil {
			return "", ContentGeneration{}, err
		}
		if err := pace(); err != nil {
			return "", ContentGeneration{}, err
		}
		final := binary.BigEndian.AppendUint64([]byte("cursus-consumer-history-prefix-end-v1\x00"), end)
		sum := sha256.Sum256(append(final, chain[:]...))
		return hex.EncodeToString(sum[:]), generation, nil
	}
	if cursor.End == end && checkpoint.complete {
		return finish()
	}
	var evidence historyGapReader
	for {
		batch, err := d.captureRetainedPrefix(ctx, cursor, rawFrameBudget{
			Bytes: retainedPageChunkBytes, Records: retainedPageChunkRecords, SegmentTransitions: retainedPageChunkTransitions,
		})
		if err != nil {
			return "", ContentGeneration{}, err
		}
		for _, frame := range batch.Frames {
			if err := ctx.Err(); err != nil {
				return "", ContentGeneration{}, err
			}
			if !frame.EOF {
				d.retainedPrefixWork.DecodedFrames++
			}
			next, message, included, done, err := d.validateRawFrame(cursor, frame, rawFramesMarkedGaps, end, batch.Tail)
			if err != nil {
				return "", ContentGeneration{}, err
			}
			gapEnd := next.End
			if included {
				gapEnd = message.Offset
			}
			if gapEnd > cursor.End {
				loaded := evidence.loaded && evidence.base == frame.Base
				entries, err := evidence.read(d.GetSegmentPath(frame.Base), frame, cursor.End, gapEnd)
				if err != nil {
					return "", ContentGeneration{}, err
				}
				if !loaded {
					d.retainedPrefixWork.HistoryEvidenceBytes += uint64(historyDigestFileOverhead + len(evidence.entries)*historyDigestEntrySize)
					if d.historyEvidenceFiles == nil {
						d.historyEvidenceFiles = make(map[string][sha256.Size]byte)
					}
					path := historyDigestPath(d.GetSegmentPath(frame.Base), frame.Size)
					if previous, ok := d.historyEvidenceFiles[path]; ok && previous != evidence.checksum {
						return "", ContentGeneration{}, ErrConsumerHistoryProofUnavailable
					}
					d.historyEvidenceFiles[path] = evidence.checksum
				}
				for i, entry := range entries {
					if i%1024 == 0 {
						if err := ctx.Err(); err != nil {
							return "", ContentGeneration{}, err
						}
					}
					chain = chainHistoryDigest(chain, entry.digest)
					d.retainedPrefixWork.HistoryHashBytes += 2 * sha256.Size
				}
			}
			if included {
				digest, err := historyRecordDigest(message)
				if err != nil {
					return "", ContentGeneration{}, err
				}
				chain = chainHistoryDigest(chain, digest)
				d.retainedPrefixWork.HistoryHashBytes += 2 * sha256.Size
			}
			cursor = next
			checkpoint.complete = done || cursor.End < tail
			if done {
				return finish()
			}
		}
		if batch.Err != nil {
			return "", ContentGeneration{}, batch.Err
		}
		if len(batch.Frames) == 0 {
			return "", ContentGeneration{}, fmt.Errorf("consumer history proof did not progress from %d", cursor.End)
		}
		if err := save(); err != nil {
			return "", ContentGeneration{}, err
		}
		if err := pace(); err != nil {
			return "", ContentGeneration{}, err
		}
	}
}

// ValidateConsumerHistoryEvidence rechecks the authenticated companions of a
// previously observed original-history prefix. A cached hash chain alone
// cannot prove that its deletion evidence remains available. Callers use the
// recovery worker, never the liveness heartbeat, for this disk work.
func ValidateConsumerHistoryEvidence(ctx context.Context, token ContentGeneration) error {
	if token.owner == nil {
		return ErrStaleContentGeneration
	}
	d := token.owner
	unlock, err := lockProofContext(ctx, &d.retainedPrefixMu)
	if err != nil {
		return err
	}
	defer unlock()
	if d.historyEvidenceGeneration != token {
		return ErrStaleContentGeneration
	}
	if err := d.CheckContentGenerationContext(ctx, token); err != nil {
		return err
	}
	started := time.Now()
	before := d.retainedPrefixWork.HistoryEvidenceBytes
	pace := func() error {
		const bytesPerSecond = 8 << 20
		bytes := d.retainedPrefixWork.HistoryEvidenceBytes - before
		delay := time.Duration(float64(bytes)/bytesPerSecond*float64(time.Second)) - time.Since(started)
		if delay <= 0 {
			return ctx.Err()
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	if err := d.validateHistoryEvidenceLocked(ctx, pace); err != nil {
		return err
	}
	return d.CheckContentGenerationContext(ctx, token)
}

func (d *DiskHandler) validateHistoryEvidenceLocked(ctx context.Context, pace func() error) error {
	if len(d.historyEvidenceFiles) == 0 {
		return ctx.Err()
	}
	buffer := make([]byte, 64<<10)
	for path, expected := range d.historyEvidenceFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		bytes, err := verifyHistoryEvidenceFile(ctx, path, expected, buffer)
		d.retainedPrefixWork.HistoryEvidenceBytes += bytes
		if err != nil {
			return err
		}
		if err := pace(); err != nil {
			return err
		}
	}
	return nil
}

func verifyHistoryEvidenceFile(ctx context.Context, path string, expected [sha256.Size]byte, buffer []byte) (uint64, error) {
	// #nosec G304 -- the companion path was captured by a verified local scan.
	file, err := os.Open(path)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrConsumerHistoryProofUnavailable, err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || info.Size() < int64(historyDigestFileOverhead+historyDigestEntrySize) ||
		info.Size() > int64(historyDigestFileOverhead+maxHistoryDigestEntries*historyDigestEntrySize) {
		return 0, ErrConsumerHistoryProofUnavailable
	}
	remaining := info.Size() - sha256.Size
	hash := sha256.New()
	var read uint64
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return read, err
		}
		count, err := io.ReadFull(file, buffer[:min(int64(len(buffer)), remaining)])
		// #nosec G115 -- io.ReadFull returns a nonnegative byte count.
		read += uint64(count)
		if err != nil {
			return read, fmt.Errorf("%w: %v", ErrConsumerHistoryProofUnavailable, err)
		}
		_, _ = hash.Write(buffer[:count])
		remaining -= int64(count)
	}
	var checksum [sha256.Size]byte
	count, err := io.ReadFull(file, checksum[:])
	// #nosec G115 -- io.ReadFull returns a nonnegative byte count.
	read += uint64(count)
	var trailing [1]byte
	n, trailingErr := file.Read(trailing[:])
	if err != nil || n != 0 || trailingErr != io.EOF || checksum != expected || [sha256.Size]byte(hash.Sum(nil)) != expected {
		return read, ErrConsumerHistoryProofUnavailable
	}
	return read, nil
}
