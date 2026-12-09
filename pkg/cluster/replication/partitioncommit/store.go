package partitioncommit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	ErrUnknown    = errors.New("partition commit authority is unknown")
	ErrFenced     = errors.New("partition commit generation is fenced")
	ErrRegression = errors.New("partition commit boundary regressed")
	ErrConflict   = errors.New("partition commit prefix conflicts")
	ErrCorrupt    = errors.New("partition commit evidence is corrupt")
)

var evidenceBucket = []byte("partition-commit-evidence-v1")

type Partition struct {
	TopicInstanceID string
	ID              int
}

// Generation identifies the controller-approved leader and effective ISR.
// ISRRevision increases on membership changes within a lifecycle.
type Generation struct {
	LifecycleEpoch uint64
	LeaderEpoch    uint64
	ISRRevision    uint64
}

func (g Generation) valid() bool {
	return g.LifecycleEpoch != 0 && g.LeaderEpoch != 0 && g.ISRRevision != 0
}

// Boundary protects the retained range [Start, End) by its prefix digest.
// An empty partition starts with the zero Boundary.
type Boundary struct {
	Start  uint64
	End    uint64
	Digest [sha256.Size]byte
}

func (b Boundary) valid() bool {
	return b == (Boundary{}) || (b.Start <= b.End && b.Digest != [sha256.Size]byte{})
}

type Evidence struct {
	Generation Generation
	Boundary   Boundary
}

// Store persists accepted commit evidence and the fence on each broker. The
// replication protocol is responsible for verifying the log prefix, authorizing
// generation changes, and collecting all required durable receipts before ACK.
type Store struct {
	db *bolt.DB
}

func Open(path string) (*Store, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("open partition commit evidence: %w", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(evidenceBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize partition commit evidence: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Read(partition Partition) (Evidence, error) {
	key, err := partition.key()
	if err != nil {
		return Evidence{}, err
	}
	var evidence Evidence
	err = s.db.View(func(tx *bolt.Tx) error {
		var err error
		evidence, err = readEvidence(tx.Bucket(evidenceBucket), key)
		return err
	})
	return evidence, err
}

// Initialize seeds a verified migration or a newly created partition. Repeating
// the same seed is safe. An existing generation or boundary cannot be replaced.
func (s *Store) Initialize(partition Partition, seed Evidence) error {
	if !seed.Generation.valid() || !seed.Boundary.valid() {
		return fmt.Errorf("invalid partition commit seed")
	}
	return s.update(partition, func(current Evidence, exists bool) (Evidence, error) {
		if exists && current != seed {
			return Evidence{}, ErrFenced
		}
		return seed, nil
	})
}

// Fence installs a successor while preserving the exact protected boundary. The
// caller presents the previous durable evidence so a concurrent commit cannot
// race with a fence prepared at a lower watermark.
func (s *Store) Fence(partition Partition, expected Evidence, next Generation) error {
	if !next.valid() || next.LifecycleEpoch != expected.Generation.LifecycleEpoch ||
		next.LeaderEpoch < expected.Generation.LeaderEpoch ||
		next.ISRRevision < expected.Generation.ISRRevision || next == expected.Generation {
		return ErrFenced
	}
	updated := Evidence{Generation: next, Boundary: expected.Boundary}
	return s.update(partition, func(current Evidence, exists bool) (Evidence, error) {
		if !exists {
			return Evidence{}, ErrUnknown
		}
		if current != expected && current != updated {
			return Evidence{}, ErrFenced
		}
		return updated, nil
	})
}

// Record installs a boundary after the caller has validated the data and ISR.
// Returning success means the evidence survived the local database sync.
func (s *Store) Record(partition Partition, evidence Evidence) error {
	if !evidence.Boundary.valid() {
		return fmt.Errorf("invalid partition commit boundary")
	}
	return s.update(partition, func(current Evidence, exists bool) (Evidence, error) {
		if !exists {
			return Evidence{}, ErrUnknown
		}
		if current.Generation != evidence.Generation {
			return Evidence{}, ErrFenced
		}
		if evidence.Boundary.End < current.Boundary.End || evidence.Boundary.Start < current.Boundary.Start {
			return Evidence{}, ErrRegression
		}
		if evidence.Boundary.End == current.Boundary.End && evidence.Boundary != current.Boundary {
			return Evidence{}, ErrConflict
		}
		return evidence, nil
	})
}

// InstallCommitted records the current Raft-backed boundary during the dual
// write phase. The caller must obtain the topic and generation from current
// committed metadata, and verify local storage before invoking this method.
func (s *Store) InstallCommitted(partition Partition, next Evidence) error {
	if !next.Generation.valid() || !next.Boundary.valid() {
		return fmt.Errorf("invalid committed partition evidence")
	}
	return s.update(partition, func(current Evidence, exists bool) (Evidence, error) {
		if !exists || current.Generation.LifecycleEpoch < next.Generation.LifecycleEpoch {
			return next, nil
		}
		if current.Generation.LifecycleEpoch != next.Generation.LifecycleEpoch ||
			current.Generation.LeaderEpoch > next.Generation.LeaderEpoch ||
			current.Generation.ISRRevision > next.Generation.ISRRevision {
			return Evidence{}, ErrFenced
		}
		if current.Boundary.End > next.Boundary.End || current.Boundary.Start > next.Boundary.Start {
			return Evidence{}, ErrRegression
		}
		if current.Boundary != (Boundary{}) && current.Boundary.Start == next.Boundary.Start &&
			current.Boundary.End == next.Boundary.End && current.Boundary.Digest != next.Boundary.Digest {
			return Evidence{}, ErrConflict
		}
		return next, nil
	})
}

func (p Partition) key() ([]byte, error) {
	if p.TopicInstanceID == "" || p.ID < 0 {
		return nil, fmt.Errorf("invalid partition commit identity")
	}
	return append(binary.BigEndian.AppendUint64(nil, uint64(p.ID)), p.TopicInstanceID...), nil
}

func (s *Store) update(partition Partition, apply func(Evidence, bool) (Evidence, error)) error {
	key, err := partition.key()
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(evidenceBucket)
		current, err := readEvidence(bucket, key)
		if err != nil && !errors.Is(err, ErrUnknown) {
			return err
		}
		exists := err == nil
		next, err := apply(current, exists)
		if err != nil {
			return err
		}
		if exists && current == next {
			return nil
		}
		body, err := json.Marshal(next)
		if err != nil {
			return err
		}
		checksum := sha256.Sum256(body)
		return bucket.Put(key, append(checksum[:], body...))
	})
}

func readEvidence(bucket *bolt.Bucket, key []byte) (Evidence, error) {
	var evidence Evidence
	data := bucket.Get(key)
	if data == nil {
		return evidence, ErrUnknown
	}
	if len(data) <= sha256.Size {
		return evidence, ErrCorrupt
	}
	body := data[sha256.Size:]
	checksum := sha256.Sum256(body)
	if !bytes.Equal(data[:sha256.Size], checksum[:]) || json.Unmarshal(body, &evidence) != nil ||
		!evidence.Generation.valid() || !evidence.Boundary.valid() {
		return Evidence{}, ErrCorrupt
	}
	return evidence, nil
}
