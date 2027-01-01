package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/metrics"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/util"
)

// Delivery retries retain the exact fingerprint and original minimum end until
// the owning attempt expires or metadata invalidates it.
func retryReplicaBootstrapRPC(ctx context.Context, call func() error) error {
	delay := 25 * time.Millisecond
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := call()
		metrics.RecordRecoveryAttempt(metrics.RecoveryReplicaRPC, err)
		var network net.Error
		transient := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &network)
		if err == nil || !transient {
			return err
		}
		if err = waitForContext(ctx, delay); err != nil {
			return err
		}
		metrics.RecordRecoveryWork(metrics.RecoveryReplicaRPC, metrics.RecoveryRetries, 1)
		delay = min(delay*2, time.Second)
	}
}

// Try the evidence-capable Begin only for consumer offsets. An unsupported
// version is rejected before the source takes ownership; other errors retain
// the original version and attempt identity.
func beginReplicaBootstrap(ctx context.Context, request fsm.BootstrapBeginRequest, call func(fsm.BootstrapBeginRequest) (fsm.BootstrapBeginResponse, error)) (fsm.BootstrapBeginResponse, error) {
	legacy := request
	if request.Topic == config.ConsumerOffsetsTopicName {
		request.Version = fsm.BootstrapHistoryBeginVersion
	}
	var response fsm.BootstrapBeginResponse
	begin := func() error {
		return retryReplicaBootstrapRPC(ctx, func() error {
			var err error
			response, err = call(request)
			return err
		})
	}
	err := begin()
	if request.IncludesConsumerHistory() && errors.Is(err, fsm.ErrBootstrapTransferUnsupported) {
		request = legacy
		err = begin()
	}
	if err == nil {
		err = response.ValidateFor(request)
	}
	return response, err
}

func (r *replicaBootstrapRecovery) sourceAddress(a *replicaBootstrapAttempt) (string, error) {
	b := r.state.GetBroker(a.request.Source.BrokerID)
	if !consumerRecoveryProcess(b) || b.IncarnationID != a.request.Source.IncarnationID || b.IncarnationEpoch != a.request.Source.IncarnationEpoch {
		return "", fsm.ErrBootstrapTransferStaleFence
	}
	return b.Addr, nil
}

func (r *replicaBootstrapRecovery) receive(ctx context.Context, a *replicaBootstrapAttempt) (result error) {
	ticket, err := r.state.PrepareReplicaBootstrapReceiver(ctx, a.request.Requester, a.request)
	if err != nil {
		return err
	}
	r.mu.Lock()
	a.ticket = ticket
	r.mu.Unlock()
	transferID := ""
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		address := a.address
		if current, err := r.sourceAddress(a); err == nil {
			address = current
		}
		_, _ = r.client.ReleaseBootstrapTransfer(releaseCtx, address, r.port, fsm.BootstrapReleaseRequest{Version: a.request.Version, Requester: a.request.Requester, AttemptID: a.request.AttemptID, TransferID: transferID})
	}
	defer release() // An uncertain Begin delivery may already own source storage.
	response, err := beginReplicaBootstrap(ctx, a.request, func(request fsm.BootstrapBeginRequest) (fsm.BootstrapBeginResponse, error) {
		address, err := r.sourceAddress(a)
		if err != nil {
			return fsm.BootstrapBeginResponse{}, err
		}
		return r.client.BeginBootstrapTransfer(ctx, address, r.port, request)
	})
	if err != nil {
		return err
	}
	transferID = response.Manifest.TransferID
	stage, err := ticket.Partition().StageBootstrapOwned(response.Manifest)
	if err != nil {
		return err
	}
	defer func() {
		cleanup := stage.Abort()
		// Durable intent owns the stage after Install. Abort cannot remove it;
		// restart/resume, rather than this transient owner, completes recovery.
		if errors.Is(cleanup, disk.ErrBootstrapPending) {
			return
		}
		r.rememberCleanup(cleanup)
		result = errors.Join(result, cleanup)
	}()
	for _, file := range response.Manifest.Files {
		for offset := int64(0); offset < file.Size; {
			chunk := fsm.BootstrapChunkRequest{Version: a.request.Version, Requester: a.request.Requester, AttemptID: a.request.AttemptID, TransferID: transferID, FileID: file.ID, Offset: offset, Size: disk.BootstrapChunkBytes}
			var data fsm.BootstrapChunkResponse
			err = retryReplicaBootstrapRPC(ctx, func() error {
				address, err := r.sourceAddress(a)
				if err != nil {
					return err
				}
				var e error
				data, e = r.readBudgetedChunk(ctx, address, chunk, file.Size, a.request.Source)
				metrics.RecordRecoveryBytes(metrics.RecoveryReplicaRPC, metrics.RecoveryTransferBytes, int64(len(data.Data)))
				return e
			})
			if err != nil {
				return err
			}
			if err = data.ValidateFor(chunk, file.Size); err != nil {
				return err
			}
			if err = ctx.Err(); err != nil {
				return err
			}
			releaseWork, admissionErr := r.ch.recoveryBudget.AcquireWork(ctx, a.request.Source.BrokerID)
			if admissionErr != nil {
				return admissionErr
			}
			err = stage.WriteChunk(file.ID, offset, data.Data)
			releaseWork()
			if err != nil {
				return err
			}
			offset += int64(len(data.Data))
		}
	}
	releaseWork, err := r.ch.recoveryBudget.AcquireWork(ctx, a.request.Source.BrokerID)
	if err != nil {
		return err
	}
	err = stage.PrepareContext(ctx)
	releaseWork()
	if err != nil {
		return err
	}
	release()
	return r.install(ctx, ticket.Partition(), response.Manifest, stage, ticket, func(protected bool) {
		r.mu.Lock()
		a.installing = protected
		r.mu.Unlock()
	})
}

func (r *replicaBootstrapRecovery) install(ctx context.Context, p *topic.Partition, manifest disk.BootstrapMetadata, receiver *disk.BootstrapReceiver, ticket *fsm.ReplicaBootstrapReceiverTicket, fenced func(bool)) (result error) {
	started := time.Now()
	util.Info("replica_recovery phase=bootstrap_install topic=%q partition=%d start=%d end=%d resume=%t", manifest.Fence.Topic, manifest.Fence.Partition, manifest.StartOffset, manifest.EndOffset, receiver == nil)
	defer func() {
		metrics.RecordRecoveryAttempt(metrics.RecoveryBootstrapInstall, result)
		util.Info("replica_recovery phase=bootstrap_install_finished topic=%q partition=%d start=%d end=%d elapsed_ms=%d error=%q", manifest.Fence.Topic, manifest.Fence.Partition, manifest.StartOffset, manifest.EndOffset, time.Since(started).Milliseconds(), fmt.Sprint(result))
	}()
	ch := r.ch
	eventSourcing := false
	if fenced != nil {
		defer fenced(false)
	}
	validate := func(resuming bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ch.Cluster.Router.BrokerID() != r.brokerID {
			return fsm.ErrBootstrapTransferStaleFence
		}
		if receiver != nil {
			if resuming {
				return fsm.ErrBootstrapTransferStaleFence
			}
			if err := r.state.ValidateReplicaBootstrapReceiverPrelocked(ticket, manifest.EndOffset); err != nil {
				return err
			}
		} else {
			if !resuming {
				return fsm.ErrBootstrapTransferStaleFence
			}
			current, _ := p.BootstrapStatus()
			if current == nil || current.TransferID != manifest.TransferID {
				return fsm.ErrBootstrapTransferStaleFence
			}
			if err := r.state.ValidateReplicaBootstrapResumePrelocked(r.brokerID, p, manifest); err != nil {
				return err
			}
		}
		var err error
		eventSourcing, err = r.state.ReplicaBootstrapEventSourcingPrelocked(p, manifest)
		if err != nil {
			return err
		}
		// Controller gates and the actual FSM fence are now held. Metadata
		// cannot change until this local attempt leaves the validated boundary.
		if fenced != nil {
			fenced(true)
		}
		return nil
	}
	detach := func() error {
		return ch.ESHandler.DetachPartitionForBootstrap(manifest.Fence.Topic, manifest.Fence.Partition)
	}
	rebuild := func(view *topic.PartitionReadView, catalog []byte) error {
		if !eventSourcing {
			if len(catalog) != 0 {
				return fmt.Errorf("ordinary topic bootstrap contains an application snapshot catalog")
			}
			// BootstrapSession already rebuilt raw producer and transaction state.
			return nil
		}
		return ch.ESHandler.RebuildBootstrapState(manifest.Fence.Topic, manifest.Fence.Partition, view, catalog, manifest.Fence.LifecycleEpoch)
	}
	if manifest.Fence.Topic == config.ConsumerOffsetsTopicName {
		// The metadata provider may itself need the sole atomic-work slot.
		// RunConsumerMetadataBootstrap acquires it after staging dependencies
		// and releases it between pending retries, before this backoff wait.
		identity := coordinator.ConsumerBootstrapIdentity{Partition: manifest.Fence.Partition, Lifecycle: manifest.Fence.LifecycleEpoch, Attempt: manifest.TransferID}
		delay := 10 * time.Millisecond
		for {
			err := ch.RunConsumerMetadataBootstrap(ctx, identity, receiver, detach, rebuild, validate)
			if fenced != nil {
				fenced(false)
			}
			if !errors.Is(err, fsm.ErrConsumerMetadataFencePending) && !errors.Is(err, ErrConsumerRecoveryPending) {
				return err
			}
			if err = waitForContext(ctx, delay); err != nil {
				return err
			}
			metrics.RecordRecoveryWork(metrics.RecoveryReplicaRPC, metrics.RecoveryRetries, 1)
			delay = min(delay*2, time.Second)
		}
	}
	releaseWork, err := r.ch.recoveryBudget.AcquireWork(ctx, manifest.Fence.SourceID)
	if err != nil {
		return err
	}
	defer releaseWork()
	defer func() {
		if result == nil && eventSourcing {
			if err := ch.ESHandler.RefreshSnapshotRetentionPartition(manifest.Fence.Topic, manifest.Fence.Partition); err != nil {
				util.Warn("Snapshot retention disabled after replica bootstrap: %v", err)
			}
		}
	}()
	releaseLifecycle, err := ch.topicLifecycleGates.acquire(ctx, manifest.Fence.Topic, false)
	if err != nil {
		return err
	}
	defer releaseLifecycle()
	writeLock := ch.partitionWriteLock(manifest.Fence.Topic, manifest.Fence.Partition)
	if err = writeLock.LockContext(ctx); err != nil {
		return err
	}
	defer writeLock.Unlock()
	return r.state.WithReplicaBootstrapInstallFence(ctx, func() error {
		if err := validate(p.BootstrapPending()); err != nil {
			return err
		}
		if err := p.PublishSnapshotVersions(nil, disk.ContentGeneration{}, nil); err != nil {
			return err
		}
		session, err := p.BeginBootstrapSession()
		if err != nil {
			return err
		}
		defer session.Close()
		if receiver != nil {
			if err = session.Install(receiver, detach); err != nil {
				return err
			}
		}
		return session.Complete(rebuild)
	})
}
