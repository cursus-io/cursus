package partitioncommit

import (
	"context"
	"encoding/hex"
	"fmt"

	"github.com/cursus-io/cursus/pkg/disk"
)

type RetainedLog interface {
	RetainedPrefixContext(context.Context, uint64, uint64) (disk.RetainedPrefixResult, error)
}

// ReadBoundary obtains the content identity used by data and witness receipts.
// The caller must arrange its data-sync policy separately and use the returned
// storage generation to fence publication against a concurrent log rewrite.
func ReadBoundary(ctx context.Context, log RetainedLog, start, end uint64) (Boundary, disk.ContentGeneration, error) {
	proof, err := log.RetainedPrefixContext(ctx, start, end)
	return decodeBoundary(start, end, proof, err)
}

// ReadAppendedBoundary obtains the same prefix identity without syncing data.
func ReadAppendedBoundary(ctx context.Context, log interface {
	CommitPrefixContext(context.Context, uint64, uint64) (disk.RetainedPrefixResult, error)
}, start, end uint64) (Boundary, disk.ContentGeneration, error) {
	proof, err := log.CommitPrefixContext(ctx, start, end)
	return decodeBoundary(start, end, proof, err)
}

func decodeBoundary(start, end uint64, proof disk.RetainedPrefixResult, err error) (Boundary, disk.ContentGeneration, error) {
	if err != nil {
		return Boundary{}, disk.ContentGeneration{}, fmt.Errorf("verify partition commit prefix: %w", err)
	}
	boundary := Boundary{Start: start, End: end}
	n, err := hex.Decode(boundary.Digest[:], []byte(proof.Proof.Digest))
	if err != nil || n != len(boundary.Digest) || proof.Proof.Version != 1 ||
		proof.Proof.Start != start || proof.Proof.End != end || !boundary.valid() {
		return Boundary{}, disk.ContentGeneration{}, ErrConflict
	}
	return boundary, proof.ContentGeneration, nil
}

// VerifyRecovery checks a disk against the retained commit receipt. It does not
// infer a lower boundary from the local log or rewrite a suffix. The caller
// must preserve the returned storage generation until publication or repair.
func (s *Store) VerifyRecovery(ctx context.Context, partition Partition, log RetainedLog) (Evidence, disk.ContentGeneration, error) {
	evidence, err := s.Read(partition)
	if err != nil {
		return Evidence{}, disk.ContentGeneration{}, err
	}
	actual, content, err := ReadBoundary(ctx, log, evidence.Boundary.Start, evidence.Boundary.End)
	if err != nil {
		return Evidence{}, disk.ContentGeneration{}, err
	}
	if evidence.Boundary != (Boundary{}) && evidence.Boundary != actual {
		return Evidence{}, disk.ContentGeneration{}, ErrConflict
	}
	return evidence, content, nil
}
