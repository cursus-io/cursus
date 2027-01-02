package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/pkg/types"
)

// consumerHistoryPagedSource keeps the certified bounds and adopted remote
// leases, but holds local partition read views only while fetching one page.
// A prefix rewrite changes the durable source identity and invalidates the
// certificate. An append beyond the captured committed end stays invisible.
type consumerHistoryPagedSource struct {
	ctx    context.Context
	reader consumerRecoveryReader
	plan   *consumerRecoveryPlan
	budget consumerHistoryReadBudget
}

var _ coordinator.ConsumerMetadataIndexReader = (*consumerHistoryPagedSource)(nil)

const (
	consumerHistoryScanPageRecords = 128
	consumerHistoryScanPageBytes   = 1 << 20
)

func newConsumerHistoryPagedSource(ctx context.Context, ch *CommandHandler, plan *consumerRecoveryPlan) *consumerHistoryPagedSource {
	recordsPerSecond := ch.Config.ConsumerHistoryScanRecordsPerSecond
	bytesPerSecond := ch.Config.ConsumerHistoryScanBytesPerSecond
	if recordsPerSecond <= 0 {
		recordsPerSecond = 2000
	}
	if bytesPerSecond <= 0 {
		bytesPerSecond = 4 << 20
	}
	reader := consumerRecoveryReader{
		ctx: ctx, views: make([]*topic.PartitionReadView, len(plan.metadata)),
		ends: plan.ends, staged: plan.staged, metadata: plan.metadata,
	}
	if t := ch.TopicManager.GetTopic(config.ConsumerOffsetsTopicName); t != nil {
		reader.indexTopicInstance = t.Definition().InstanceID
	}
	return &consumerHistoryPagedSource{
		ctx: ctx, reader: reader, plan: plan,
		budget: consumerHistoryReadBudget{recordsPerSecond: int64(recordsPerSecond), bytesPerSecond: int64(bytesPerSecond)},
	}
}

// A page or source check concerns only its requested partition. The cut vector
// and identities are captured once and checked again under the live publication
// fence. Holding unrelated read views while reading or syncing local storage
// would unnecessarily block their consumer commits and ownership changes.
func (s *consumerHistoryPagedSource) withPartition(partition int, fn func(consumerHistorySource) error) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if partition < 0 || partition >= len(s.plan.local) {
		return ErrConsumerRecoveryPending
	}
	source := consumerHistorySource{&s.reader}
	p := s.plan.local[partition]
	if p == nil {
		if s.plan.staged == nil {
			return ErrConsumerRecoveryPending
		}
		return fn(source)
	}
	if p.BootstrapPending() || p.SnapshotRecoveryPending() || !p.HWMKnown() {
		return ErrConsumerRecoveryPending
	}
	if err := p.RecoveryError(); err != nil {
		return err
	}
	return p.WithReadViewContext(s.ctx, func(view *topic.PartitionReadView) error {
		if err := view.UseConsumerHistoryScanCache(); err != nil {
			return err
		}
		if view.CommittedEnd() < s.plan.ends[partition] {
			return fmt.Errorf("%w: partition %d committed end is below the captured cut", ErrConsumerRecoveryPending, partition)
		}
		s.reader.views[partition] = view
		defer func() { s.reader.views[partition] = nil }()
		return fn(source)
	})
}

func (s *consumerHistoryPagedSource) ExistingPartitionCount(string) (int, error) {
	return len(s.plan.local), s.ctx.Err()
}

func (s *consumerHistoryPagedSource) EarliestTopicOffset(name string, partition int) (uint64, error) {
	var first uint64
	err := s.withPartition(partition, func(source consumerHistorySource) (err error) {
		first, err = source.EarliestTopicOffset(name, partition)
		return err
	})
	return first, err
}

func (s *consumerHistoryPagedSource) EndTopicOffset(name string, partition int) (uint64, error) {
	var end uint64
	err := s.withPartition(partition, func(source consumerHistorySource) (err error) {
		end, err = source.EndTopicOffset(name, partition)
		return err
	})
	return end, err
}

func (s *consumerHistoryPagedSource) ConsumerMetadataIndexIdentity(partition int) (string, error) {
	var identity string
	err := s.withPartition(partition, func(source consumerHistorySource) (err error) {
		identity, err = source.ConsumerMetadataIndexIdentity(partition)
		return err
	})
	return identity, err
}

func (s *consumerHistoryPagedSource) ReadCommittedConsumerMetadata(name string, partition int, next uint64, max int) ([]types.Message, error) {
	if max <= 0 {
		return nil, s.ctx.Err()
	}
	end := s.plan.ends[partition]
	for cursor := next; cursor < end; {
		var messages []types.Message
		var scanNext uint64
		var scannedRecords, payloadBytes, decodedBytes int
		var local bool
		err := s.withPartition(partition, func(source consumerHistorySource) (err error) {
			local = source.views[partition] != nil
			if !local {
				messages, err = source.ReadCommittedConsumerMetadata(name, partition, cursor, min(max, consumerHistoryScanPageRecords))
				scanNext = end
				scannedRecords = len(messages)
				payloadBytes = consumerHistoryPayloadBytes(messages)
				decodedBytes = payloadBytes
				return err
			}
			messages, scanNext, scannedRecords, payloadBytes, decodedBytes, err = source.views[partition].ReadCommittedMetadataPageThrough(cursor, end, min(max, consumerHistoryScanPageRecords), consumerHistoryScanPageRecords, consumerHistoryScanPageBytes)
			return err
		})
		if err != nil {
			return nil, err
		}
		if local {
			metrics.ConsumerHistoryReadRecords.Add(float64(scannedRecords - len(messages)))
			metrics.ConsumerHistoryReadPayloadBytes.Add(float64(payloadBytes - consumerHistoryPayloadBytes(messages)))
		}
		if err := s.budget.waitWork(s.ctx, scannedRecords, decodedBytes); err != nil {
			return nil, err
		}
		if len(messages) != 0 {
			return messages, nil
		}
		if scanNext <= cursor {
			return nil, fmt.Errorf("consumer history scan did not advance at %d:%d", partition, cursor)
		}
		cursor = scanNext
	}
	return nil, s.ctx.Err()
}

func consumerHistoryPayloadBytes(messages []types.Message) int {
	bytes := 0
	for _, message := range messages {
		bytes += len(message.Key) + len(message.Payload)
	}
	return bytes
}

func (s *consumerHistoryPagedSource) ReadRawConsumerMetadataIndex(partition int, next uint64, max int) ([]types.Message, error) {
	var messages []types.Message
	err := s.withPartition(partition, func(source consumerHistorySource) (err error) {
		messages, err = source.ReadRawConsumerMetadataIndex(partition, next, min(max, consumerHistoryScanPageRecords))
		return err
	})
	if err != nil {
		return nil, err
	}
	return messages, s.budget.wait(s.ctx, messages)
}

func (s *consumerHistoryPagedSource) SyncConsumerMetadataIndex() error {
	for partition := range s.plan.local {
		if err := s.withPartition(partition, func(source consumerHistorySource) error {
			if view := source.views[partition]; view != nil {
				return view.SyncConsumerReplayIndex(s.ctx)
			}
			_, err := source.ConsumerMetadataIndexIdentity(partition)
			return err
		}); err != nil {
			return err
		}
	}
	return s.ctx.Err()
}

// The budget is cumulative over the whole certificate, including all passes
// and retries. Waiting happens after the read view has been released.
type consumerHistoryReadBudget struct {
	started          time.Time
	records, bytes   int64
	recordsPerSecond int64
	bytesPerSecond   int64
}

func (b *consumerHistoryReadBudget) wait(ctx context.Context, messages []types.Message) error {
	return b.waitWork(ctx, len(messages), consumerHistoryPayloadBytes(messages))
}

func (b *consumerHistoryReadBudget) waitWork(ctx context.Context, records, bytes int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if records == 0 && bytes == 0 {
		return nil
	}
	if b.started.IsZero() {
		b.started = time.Now()
	}
	b.records += int64(records)
	b.bytes += int64(bytes)
	recordDelay := time.Duration(float64(b.records) / float64(b.recordsPerSecond) * float64(time.Second))
	byteDelay := time.Duration(float64(b.bytes) / float64(b.bytesPerSecond) * float64(time.Second))
	delay := max(recordDelay, byteDelay) - time.Since(b.started)
	if delay <= 0 {
		return nil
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
