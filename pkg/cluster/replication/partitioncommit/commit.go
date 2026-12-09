package partitioncommit

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/cursus-io/cursus/pkg/types"
)

var ErrCommitUncertain = errors.New("partition commit outcome is uncertain")
var ErrAuthorityPending = errors.New("partition commit authority has not applied")
var ErrRetiredPrefix = errors.New("partition commit proof starts before the retained log")

// RetiredPrefixError reports the first locally retained offset for a witness
// whose requested proof starts before the log.
type RetiredPrefixError struct{ FirstOffset uint64 }

func (e *RetiredPrefixError) Error() string {
	return fmt.Sprintf("%s (first offset %d)", ErrRetiredPrefix, e.FirstOffset)
}

func (e *RetiredPrefixError) Unwrap() error { return ErrRetiredPrefix }

// Replica identifies an ISR member's current process. A restarted process
// cannot use receipts issued by the previous incarnation of the same broker.
type Replica struct {
	ID          string
	Incarnation string
}

type DataReceipt struct {
	Partition Partition
	Replica   Replica
	Evidence  Evidence
	Synced    bool
}

type WitnessReceipt struct {
	Partition Partition
	Replica   Replica
	Evidence  Evidence
}

type WitnessRequest struct {
	Topic             string
	Partition         Partition
	Leader            string
	LocalCommit       bool
	Readmission       bool
	RequireExact      bool `json:",omitempty"`
	SourceIncarnation string
	Target            Replica
	Evidence          Evidence
	Recovery          *RecoveryExchange `json:",omitempty"`
}

const (
	RecoveryProbe  = "probe"
	RecoveryFetch  = "fetch"
	RecoveryAppend = "append"
)

// RecoveryExchange is carried by the internal witness command. Every page is
// bound to the exact leader, ISR revision, topic instance and target process.
type RecoveryExchange struct {
	Operation string
	Prefix    Boundary
	Messages  []types.Message `json:",omitempty"`
}

type RecoveryReply struct {
	Evidence    Evidence
	Offset      uint64
	FirstOffset uint64          `json:",omitempty"`
	Messages    []types.Message `json:",omitempty"`
}

type InstallWitness func(context.Context, Replica, Partition, Evidence) (WitnessReceipt, error)

// Commit certifies one partition boundary for the current effective ISR. Its
// caller owns the active generation, verifies append receipts and holds the
// partition's write order. A failed installation leaves an uncertain result,
// so retry the same boundary or resolve it through a fenced promotion.
func Commit(ctx context.Context, partition Partition, evidence Evidence, isr []Replica, minISR int, syncData bool, receipts []DataReceipt, install InstallWitness) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := partition.key(); err != nil {
		return err
	}
	if !evidence.Generation.valid() || !evidence.Boundary.valid() || install == nil {
		return fmt.Errorf("invalid partition commit request")
	}
	if minISR <= 0 || len(isr) < minISR {
		return fmt.Errorf("insufficient ISR for partition commit: got %d, need %d", len(isr), minISR)
	}
	members := make(map[string]Replica, len(isr))
	for _, member := range isr {
		if member.ID == "" || member.Incarnation == "" || members[member.ID] != (Replica{}) {
			return fmt.Errorf("invalid or repeated ISR member %q", member.ID)
		}
		members[member.ID] = member
	}
	if len(receipts) != len(members) {
		return fmt.Errorf("partition commit needs an append receipt from every ISR member")
	}
	for _, receipt := range receipts {
		if member, ok := members[receipt.Replica.ID]; !ok || member != receipt.Replica ||
			receipt.Partition != partition || receipt.Evidence != evidence || (syncData && !receipt.Synced) {
			return fmt.Errorf("partition append receipt does not match ISR member %q and boundary", receipt.Replica.ID)
		}
		delete(members, receipt.Replica.ID)
	}

	var witnesses sync.WaitGroup
	outcomes := make(chan error, len(isr))
	for _, member := range isr {
		witnesses.Go(func() {
			receipt, err := install(ctx, member, partition, evidence)
			if err != nil {
				outcomes <- fmt.Errorf("persist partition commit on %s: %w", member.ID, err)
			} else if receipt != (WitnessReceipt{Partition: partition, Replica: member, Evidence: evidence}) {
				outcomes <- fmt.Errorf("partition commit receipt does not match ISR member %q and boundary", member.ID)
			}
		})
	}
	witnesses.Wait()
	close(outcomes)
	for err := range outcomes {
		return errors.Join(ErrCommitUncertain, err)
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(ErrCommitUncertain, err)
	}
	return nil
}
