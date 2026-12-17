package fsm

import (
	"context"
	"errors"

	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/util"
)

// Ordinary pages obey the requested quantum. A first valid oversized record
// retries once with one record and the existing storage/wire maximum. This is
// the same progress contract required by cleanup, without changing its reader.
func readRecoveryPage(ctx context.Context, read func(context.Context, uint64, uint64, int, int) (disk.RetainedPage, error), start, end uint64, records, bytes int) (disk.RetainedPage, error) {
	if bytes == 0 {
		bytes = util.MaxMessageSize
	}
	page, err := read(ctx, start, end, records, bytes)
	if errors.Is(err, disk.ErrRetainedPageLimit) && bytes < util.MaxMessageSize {
		return read(ctx, start, end, 1, util.MaxMessageSize)
	}
	return page, err
}
