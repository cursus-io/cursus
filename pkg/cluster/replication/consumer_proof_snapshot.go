package replication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc64"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/hashicorp/raft"
)

// Snapshot files are consumed from offline copies. FileSnapshotStore performs
// a write probe even when only opened for reading, so inspect the files here.
type consumerProofSnapshotMeta struct {
	raft.SnapshotMeta
	CRC []byte
}

type consumerProofSnapshot struct {
	dir      string
	meta     consumerProofSnapshotMeta
	fields   map[string]json.RawMessage
	recovery *coordinator.ConsumerRecoveryEnvelope
}

// StagedConsumerProofSnapshot locates a detached Raft snapshot with verified recovery evidence.
type StagedConsumerProofSnapshot struct {
	Snapshot string `json:"snapshot"`
	Index    uint64 `json:"index"`
	Term     uint64 `json:"term"`
}

func readConsumerProofSnapshot(dir string) (*consumerProofSnapshot, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	metaBytes, err := root.ReadFile("meta.json")
	if err != nil {
		return nil, err
	}
	snapshot := &consumerProofSnapshot{dir: dir}
	if err := json.Unmarshal(metaBytes, &snapshot.meta); err != nil {
		return nil, fmt.Errorf("invalid Raft metadata: %w", err)
	}
	meta := snapshot.meta
	if meta.Version != 1 || meta.ID != filepath.Base(dir) || meta.Index == 0 || meta.Term == 0 ||
		meta.ConfigurationIndex == 0 || meta.ConfigurationIndex > meta.Index || len(meta.Configuration.Servers) == 0 {
		return nil, fmt.Errorf("unexpected Raft snapshot metadata")
	}

	state, err := root.ReadFile("state.bin")
	if err != nil {
		return nil, err
	}
	if meta.Size != int64(len(state)) || !bytes.Equal(meta.CRC, snapshotChecksum(state)) {
		return nil, fmt.Errorf("Raft snapshot size or checksum mismatch")
	}
	if err := json.Unmarshal(state, &snapshot.fields); err != nil {
		return nil, fmt.Errorf("invalid FSM snapshot: %w", err)
	}
	var applied uint64
	if err := json.Unmarshal(snapshot.fields["applied"], &applied); err != nil || applied == 0 || applied > meta.Index {
		return nil, fmt.Errorf("invalid FSM applied index")
	}
	if envelope, exists := snapshot.fields["consumerRecovery"]; exists {
		if err := json.Unmarshal(envelope, &snapshot.recovery); err != nil {
			return nil, fmt.Errorf("invalid consumer recovery envelope: %w", err)
		}
		if err := coordinator.ValidateConsumerRecoveryEnvelope(snapshot.recovery); err != nil {
			return nil, fmt.Errorf("invalid consumer recovery envelope: %w", err)
		}
	}
	return snapshot, nil
}

func snapshotChecksum(data []byte) []byte {
	digest := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = digest.Write(data)
	return digest.Sum(nil)
}

// StageConsumerProofSnapshot copies an independently trusted recovery envelope only at the identical Raft cut.
// Both input snapshots remain read-only. The returned snapshot belongs to a new artifact directory.
func StageConsumerProofSnapshot(legacyDir, proofDir, outputDir string) (StagedConsumerProofSnapshot, error) {
	legacy, err := readConsumerProofSnapshot(legacyDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("legacy snapshot: %w", err)
	}
	proof, err := readConsumerProofSnapshot(proofDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("proof snapshot: %w", err)
	}
	if legacy.recovery != nil && legacy.recovery.KnownComplete {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("legacy snapshot already has complete consumer recovery evidence")
	}
	if proof.recovery == nil || !proof.recovery.KnownComplete {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("proof snapshot lacks complete consumer recovery evidence")
	}
	if legacy.recovery != nil {
		if legacy.recovery.RaftCompatibilityKnown && !reflect.DeepEqual(legacy.recovery.RaftCompatibilityState, proof.recovery.RaftCompatibilityState) {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("proof snapshot conflicts with known legacy Raft compatibility state")
		}
		if legacy.recovery.SourcePartitionsKnown && !reflect.DeepEqual(legacy.recovery.SourcePartitions, proof.recovery.SourcePartitions) {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("proof snapshot conflicts with known legacy source partitions")
		}
	}
	meta, donor := legacy.meta, proof.meta
	if meta.Version != donor.Version || meta.Index != donor.Index || meta.Term != donor.Term ||
		meta.ConfigurationIndex != donor.ConfigurationIndex || !reflect.DeepEqual(meta.Configuration, donor.Configuration) ||
		!bytes.Equal(meta.Peers, donor.Peers) {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("legacy and proof snapshots do not represent the same Raft cut")
	}

	// Preserve all FSM state. Agreement on offsets or HWMs alone cannot
	// establish agreement on ownership, transaction state or topology.
	envelope := proof.fields["consumerRecovery"]
	delete(legacy.fields, "consumerRecovery")
	delete(proof.fields, "consumerRecovery")
	left, err := json.Marshal(legacy.fields)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	right, err := json.Marshal(proof.fields)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	if !bytes.Equal(left, right) {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("legacy and proof snapshots differ outside consumer recovery evidence")
	}
	legacy.fields["consumerRecovery"] = envelope
	state, err := json.Marshal(legacy.fields)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}

	outputDir, err = filepath.Abs(outputDir)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(outputDir))
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	outputDir = filepath.Join(parent, filepath.Base(outputDir))
	for _, input := range []string{legacy.dir, proof.dir} {
		// Refuse output anywhere in the input Raft directory, even via a symlink.
		root := filepath.Dir(filepath.Dir(input))
		rel, err := filepath.Rel(root, outputDir)
		if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return StagedConsumerProofSnapshot{}, fmt.Errorf("the staging directory must be outside both input Raft directories")
		}
	}

	meta.Size = int64(len(state))
	meta.CRC = snapshotChecksum(state)
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return StagedConsumerProofSnapshot{}, err
	}
	if err := os.Mkdir(outputDir, 0o700); err != nil {
		return StagedConsumerProofSnapshot{}, fmt.Errorf("create new staging directory: %w", err)
	}
	staged := filepath.Join(outputDir, meta.ID)
	if err := writeStagedConsumerProof(staged, state, metaBytes); err != nil {
		_ = os.Remove(outputDir)
		return StagedConsumerProofSnapshot{}, err
	}
	return StagedConsumerProofSnapshot{Snapshot: staged, Index: meta.Index, Term: meta.Term}, nil
}

func writeStagedConsumerProof(dir string, state, meta []byte) (err error) {
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	statePath, metaPath := filepath.Join(dir, "state.bin"), filepath.Join(dir, "meta.json.tmp")
	defer func() {
		if err != nil {
			_ = os.Remove(metaPath)
			_ = os.Remove(statePath)
			_ = os.Remove(dir)
		}
	}()

	// The metadata file is the discoverable marker. Publish it only after the
	// staged payload is written and synced. The input directories are immutable.
	for _, file := range []struct {
		path string
		data []byte
	}{{statePath, state}, {metaPath, meta}} {
		f, err := os.OpenFile(file.path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		_, writeErr := f.Write(file.data)
		if writeErr == nil {
			writeErr = f.Sync()
		}
		closeErr := f.Close()
		if writeErr != nil {
			return writeErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return os.Rename(metaPath, filepath.Join(dir, "meta.json"))
}
