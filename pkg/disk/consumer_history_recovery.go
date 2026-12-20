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
	// #nosec G304 -- the companion evidence path is derived from a local log.
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrConsumerHistoryProofUnavailable
		}
		return nil, err
	}
	defer func() { _ = file.Close() }()
	const max = len(historyDigestMagic) + maxHistoryDigestEntries*historyDigestEntrySize + sha256.Size
	data, err := io.ReadAll(io.LimitReader(file, int64(max)+1))
	if err != nil {
		return nil, err
	}
	if len(data) < len(historyDigestMagic)+sha256.Size || len(data) > max ||
		string(data[:len(historyDigestMagic)]) != historyDigestMagic {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	body, checksum := data[:len(data)-sha256.Size], data[len(data)-sha256.Size:]
	if sha256.Sum256(body) != [sha256.Size]byte(checksum) {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	body = body[len(historyDigestMagic):]
	if len(body) == 0 || len(body)%historyDigestEntrySize != 0 {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	entries := make([]historyDigest, 0, len(body)/historyDigestEntrySize)
	for len(body) != 0 {
		offset := binary.BigEndian.Uint64(body)
		if len(entries) != 0 && offset <= entries[len(entries)-1].offset {
			return nil, ErrConsumerHistoryProofUnavailable
		}
		entries = append(entries, historyDigest{offset: offset, digest: [sha256.Size]byte(body[8:historyDigestEntrySize])})
		body = body[historyDigestEntrySize:]
	}
	return entries, nil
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
	base    uint64
	entries []historyDigest
	loaded  bool
}

func (r *historyGapReader) read(logPath string, frame rawFrame, start, end uint64) ([]historyDigest, error) {
	if !frame.Marked {
		return nil, ErrConsumerHistoryProofUnavailable
	}
	if !r.loaded || r.base != frame.Base {
		entries, err := readHistoryDigests(historyDigestPath(logPath, frame.Size))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrConsumerHistoryProofUnavailable, err)
		}
		r.entries, r.base, r.loaded = entries, frame.Base, true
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
	seed := sha256.Sum256(binary.BigEndian.AppendUint64([]byte("cursus-consumer-history-prefix-v1\x00"), start))
	checkpoint, tail, err := d.retainedPrefixSnapshot(ctx, generation, start, end, true, false, &d.consumerHistoryPrefixes, seed)
	if err != nil {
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
