package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/cursus-io/cursus/pkg/cluster/replication/fsm"
	"github.com/cursus-io/cursus/pkg/transaction"
	"github.com/cursus-io/cursus/util"
	"github.com/google/uuid"
	"github.com/hashicorp/raft"
)

type ServiceDiscovery interface {
	Register() error
	Deregister() error
	DiscoverBrokers() ([]fsm.BrokerInfo, error)
	AddNode(nodeID string, addr string) (string, error)
	RemoveNode(nodeID string) (string, error)
	UpdateHeartbeat(nodeID string)
	HandleHeartbeat(nodeID string, proofs []fsm.ISRCatchupProof) error
	FetchReplicaCatchup(request fsm.ReplicaCatchupRequest) (fsm.ReplicaCatchupBatch, error)
	StartReconciler(ctx context.Context)
	Reconcile()
}

// LocalRegistrationProvider shares the process-owned registration between direct
// Raft registration and forwarding to the leader without expanding discovery mocks.
type LocalRegistrationProvider interface {
	LocalRegistrationPayload() ([]byte, error)
}

type serviceDiscovery struct {
	rm               RaftManager
	fsm              *fsm.BrokerFSM
	brokerID         string
	addr             string
	clientAddr       string
	failureDomain    string
	incarnationID    string
	heartbeatTimeout time.Duration

	livenessMu       sync.RWMutex
	lastSeen         map[string]time.Time
	leaderSince      time.Time
	leaderTerm       uint64
	bootstrapMu      sync.RWMutex
	bootstrapSource  BootstrapTransferSource
	recoveryProtocol int
	reconcileMu      sync.Mutex
	reconcileCancel  context.CancelFunc
	reconcileDone    chan struct{}
	reconcileClosed  bool
}

func NewServiceDiscoveryImpl(rm RaftManager, brokerID, addr, clientAddr string) *serviceDiscovery {
	sd := &serviceDiscovery{
		rm:               rm,
		brokerID:         brokerID,
		addr:             addr,
		clientAddr:       clientAddr,
		incarnationID:    uuid.NewString(),
		heartbeatTimeout: 5 * time.Second,
		lastSeen:         make(map[string]time.Time),
	}
	if rm != nil {
		sd.fsm = rm.GetFSM()
	}
	return sd
}

// BrokerIncarnationID is carried by leader-directed heartbeats. It is process
// local, while its assigned epoch is part of the replicated BrokerInfo.
func (sd *serviceDiscovery) BrokerIncarnationID() string { return sd.incarnationID }

func NewServiceDiscovery(rm RaftManager, brokerID, addr, clientAddr string) ServiceDiscovery {
	return NewServiceDiscoveryImpl(rm, brokerID, addr, clientAddr)
}

// NewServiceDiscoveryWithFailureDomain binds the process's deployment label.
func NewServiceDiscoveryWithFailureDomain(rm RaftManager, brokerID, addr, clientAddr, failureDomain string) ServiceDiscovery {
	sd := NewServiceDiscoveryImpl(rm, brokerID, addr, clientAddr)
	sd.failureDomain = failureDomain
	return sd
}

// LocalRegistrationPayload is the sole owner of local advertised capabilities.
// Capability remains zero until the installed runtime is explicitly activated.
func (sd *serviceDiscovery) LocalRegistrationPayload() ([]byte, error) {
	sd.bootstrapMu.RLock()
	version := sd.recoveryProtocol
	source := sd.bootstrapSource
	sd.bootstrapMu.RUnlock()
	ready := false
	if provider, ok := source.(interface{ ConsumerRoutingRecoveryReady() bool }); ok && version >= fsm.BootstrapRecoveryProtocolVersion {
		ready = provider.ConsumerRoutingRecoveryReady()
	}
	broker := &fsm.BrokerInfo{
		ID:                           sd.brokerID,
		Addr:                         sd.addr,
		ClientAddr:                   sd.clientAddr,
		FailureDomain:                sd.failureDomain,
		Status:                       "active",
		LastSeen:                     time.Now(),
		IncarnationID:                sd.incarnationID,
		TransactionCoordinatorShards: sd.transactionCoordinatorShardCount(),
		LifecycleProtocol:            fsm.BrokerProtocolVersionCurrent,
		RecoveryProtocol:             version,
		ConsumerRoutingReady:         ready,
		PartitionCommitEvidence:      sd.fsm != nil && sd.fsm.HasPartitionCommitStore(),
		PartitionLocalCommit:         sd.fsm != nil && sd.fsm.PartitionLocalCommitReady(),
		PartitionLocalReadmission:    sd.fsm != nil && sd.fsm.PartitionLocalCommitReady(),
	}
	if version >= fsm.ConsumerEmptyISRRecoveryProtocolVersion && sd.fsm != nil {
		broker.ConsumerRecoveryDefaultMinISR = sd.fsm.ConfiguredMinISR()
	}
	return json.Marshal(broker)
}

// Register submits this process's current registration locally. Callers own
// forwarding, retry policy and final-failure diagnostics.
func (sd *serviceDiscovery) Register() error {
	data, err := sd.LocalRegistrationPayload()
	if err != nil {
		return fmt.Errorf("marshal broker info: %w", err)
	}

	if err := sd.rm.ApplyCommand("REGISTER", data); err != nil {
		// The caller may still forward to the leader. Report only the final
		// outcome there, with retry-aware logging, rather than each local failure.
		return err
	}

	util.Info("Successfully registered broker %s", sd.brokerID)
	return nil
}

func (sd *serviceDiscovery) Deregister() error {
	if sd.fsm == nil {
		return fmt.Errorf("broker_deregistration_fenced broker=%s reason=fsm_unavailable", sd.brokerID)
	}
	broker := sd.fsm.GetBroker(sd.brokerID)
	if broker == nil {
		return fmt.Errorf("broker_deregistration_fenced broker=%s reason=registration_not_found", sd.brokerID)
	}
	if broker.IncarnationID != "" && broker.IncarnationID != sd.incarnationID {
		return fmt.Errorf("broker_deregistration_fenced broker=%s reason=incarnation_mismatch", sd.brokerID)
	}
	data, err := marshalBrokerDeregistration(broker)
	if err != nil {
		util.Error("Failed to marshal payload: %v", err)
		return fmt.Errorf("marshal payload: %w", err)
	}
	if err := sd.rm.ApplyCommand("DEREGISTER", data); err != nil {
		util.Error("Failed to deregister broker %s: %v", sd.brokerID, err)
		return err
	}

	util.Info("Successfully deregistered broker %s via Raft", sd.brokerID)
	return nil
}

func (sd *serviceDiscovery) DiscoverBrokers() ([]fsm.BrokerInfo, error) {
	brokers := sd.fsm.GetBrokers()
	return brokers, nil
}

func (sd *serviceDiscovery) UpdateHeartbeat(nodeID string) {
	sd.UpdateHeartbeatWithIncarnation(nodeID, "")
}

// ValidateHeartbeat rejects stale broker processes before they can refresh ISR
// liveness or submit catch-up proofs.
func (sd *serviceDiscovery) ValidateHeartbeat(nodeID, incarnationID string) error {
	if sd.rm == nil || !sd.rm.IsLeader() || sd.fsm == nil {
		return nil
	}
	broker := sd.fsm.GetBroker(nodeID)
	if broker == nil {
		return fmt.Errorf("broker_heartbeat_fenced broker=%s reason=registration_not_found", nodeID)
	}
	if broker.IncarnationID != "" && incarnationID != broker.IncarnationID {
		return fmt.Errorf("broker_heartbeat_fenced broker=%s reason=incarnation_mismatch", nodeID)
	}
	return nil
}

// UpdateHeartbeatWithIncarnation accepts liveness only on the Raft leader.
// Followers must not create a second membership view from their local socket
// observations. The resulting active/inactive transition is still committed
// through Raft before it becomes visible to coordinator routing.
func (sd *serviceDiscovery) UpdateHeartbeatWithIncarnation(nodeID, incarnationID string) {
	if err := sd.ValidateHeartbeat(nodeID, incarnationID); err != nil {
		util.Warn("Ignoring fenced heartbeat from broker %s: %v", nodeID, err)
		return
	}
	if sd.rm != nil {
		if manager := sd.rm.GetISRManager(); manager != nil {
			manager.UpdateHeartbeat(nodeID)
		}
	}
	if sd.rm == nil || !sd.rm.IsLeader() || sd.fsm == nil {
		return
	}
	broker := sd.fsm.GetBroker(nodeID)
	if broker == nil {
		return
	}
	if broker.IncarnationID != "" && incarnationID != broker.IncarnationID {
		util.Warn("Ignoring fenced heartbeat from broker %s", nodeID)
		return
	}
	sd.livenessMu.Lock()
	sd.lastSeen[nodeID] = time.Now()
	sd.livenessMu.Unlock()
	if broker.Status == "active" {
		return
	}
	broker.Status = "active"
	broker.LastSeen = time.Now()
	broker.TransactionCoordinatorShards = sd.transactionCoordinatorShardCount()
	data, err := json.Marshal(broker)
	if err == nil {
		if err := sd.rm.ApplyCommand("REGISTER", data); err != nil {
			util.Warn("Failed to reactivate broker %s after heartbeat: %v", nodeID, err)
		}
	}
}

func (sd *serviceDiscovery) HandleHeartbeat(nodeID string, proofs []fsm.ISRCatchupProof) error {
	if sd.rm == nil || sd.rm.GetISRManager() == nil {
		return nil
	}
	manager := sd.rm.GetISRManager()
	return manager.SubmitCatchupProofs(nodeID, proofs)
}

// ContextReplicaCatchupSource is optional for compatibility with existing service
// discovery implementations. The production service always implements it.
type ContextReplicaCatchupSource interface {
	FetchReplicaCatchupContext(context.Context, fsm.ReplicaCatchupRequest) (fsm.ReplicaCatchupBatch, error)
}

func (sd *serviceDiscovery) FetchReplicaCatchup(request fsm.ReplicaCatchupRequest) (fsm.ReplicaCatchupBatch, error) {
	return sd.FetchReplicaCatchupContext(context.Background(), request)
}

func (sd *serviceDiscovery) FetchReplicaCatchupContext(ctx context.Context, request fsm.ReplicaCatchupRequest) (fsm.ReplicaCatchupBatch, error) {
	if ctx == nil {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("catch-up requires context")
	}
	if err := ctx.Err(); err != nil {
		return fsm.ReplicaCatchupBatch{}, err
	}
	if sd.fsm == nil {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("FSM is unavailable")
	}
	metadata := sd.fsm.GetPartitionMetadata(fmt.Sprintf("%s-%d", request.Topic, request.Partition))
	if metadata == nil {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("partition metadata not found")
	}
	sourceBroker := request.SourceBroker
	if sourceBroker == "" {
		sourceBroker = request.Leader
	}
	if sourceBroker != sd.brokerID {
		return fsm.ReplicaCatchupBatch{}, fmt.Errorf("broker %s is not selected catch-up source %s", sd.brokerID, sourceBroker)
	}
	if request.RecoveryProtocol > 0 {
		local := sd.fsm.GetBroker(sd.brokerID)
		if local == nil || local.Status != "active" || local.IncarnationID != sd.incarnationID || local.IncarnationEpoch == 0 || local.RecoveryProtocol < request.RecoveryProtocol {
			return fsm.ReplicaCatchupBatch{}, fmt.Errorf("catch-up source process registration is not current")
		}
	}
	return sd.fsm.FetchReplicaCatchupContext(ctx, request)
}

func (sd *serviceDiscovery) AddNode(nodeID string, addr string) (string, error) {
	return sd.AddNodeWithTransactionCoordinatorShards(nodeID, addr, sd.transactionCoordinatorShardCount())
}

func (sd *serviceDiscovery) AddNodeWithTransactionCoordinatorShards(nodeID string, addr string, shardCount int) (string, error) {
	return sd.AddNodeWithRegistration(nodeID, addr, shardCount, nil)
}

func (sd *serviceDiscovery) AddNodeWithRegistration(nodeID string, addr string, shardCount int, registration *fsm.BrokerInfo) (string, error) {
	leaderAddr := sd.rm.GetLeaderAddress()
	if !sd.rm.IsLeader() {
		return leaderAddr, fmt.Errorf("not leader; contact leader at %s", leaderAddr)
	}
	clusterShardCount := sd.fsm.TransactionCoordinatorShardCount()
	if shardCount == 0 {
		shardCount = transaction.DefaultCoordinatorShardCount
	}
	if shardCount != clusterShardCount {
		return leaderAddr, fmt.Errorf("transaction coordinator shard count mismatch: broker=%s configured=%d cluster=%d", nodeID, shardCount, clusterShardCount)
	}
	future := sd.rm.GetConfiguration()
	if err := future.Error(); err != nil {
		return leaderAddr, fmt.Errorf("get raft configuration: %w", err)
	}
	for _, server := range future.Configuration().Servers {
		if string(server.ID) != nodeID || server.Suffrage != raft.Voter {
			continue
		}
		if string(server.Address) != addr {
			return leaderAddr, fmt.Errorf("broker %s already belongs to raft at %s, not %s", nodeID, server.Address, addr)
		}
		return leaderAddr, nil
	}

	if registration == nil || registration.ID != nodeID || registration.Addr != addr || registration.Status != "active" ||
		registration.IncarnationID == "" || registration.RecoveryProtocol != fsm.RecoveryProtocolVersionCurrent ||
		registration.LifecycleProtocol != fsm.BrokerProtocolVersionCurrent || registration.TransactionCoordinatorShards != shardCount {
		return leaderAddr, fmt.Errorf("new voter requires current process registration and installed recovery runtime")
	}
	if sd.fsm.HasPartitionLocalCommitAuthority() && (!registration.PartitionCommitEvidence || !registration.PartitionLocalCommit || !registration.PartitionLocalReadmission) {
		return leaderAddr, fmt.Errorf("new voter requires the partition-local commit recovery format")
	}
	membership, ok := sd.rm.(interface {
		AddVoterAtIndex(string, string, uint64) error
	})
	if !ok {
		return leaderAddr, fmt.Errorf("conditional voter admission unavailable")
	}
	configurationIndex := future.Index()
	if configurationIndex == 0 {
		provider, available := sd.rm.(interface {
			VoterAdmissionIndex(raft.Configuration) (uint64, error)
		})
		if !available {
			return leaderAddr, fmt.Errorf("conditional voter admission index unavailable")
		}
		var err error
		configurationIndex, err = provider.VoterAdmissionIndex(future.Configuration())
		if err != nil {
			return leaderAddr, err
		}
	}
	if configurationIndex == 0 {
		return leaderAddr, fmt.Errorf("conditional voter admission index is zero")
	}
	broker := *registration
	broker.IncarnationEpoch = 0 // Only REGISTER assigns the durable process epoch.
	broker.LastSeen = time.Now()
	data, err := json.Marshal(&broker)
	if err != nil {
		return leaderAddr, fmt.Errorf("marshal voter registration: %w", err)
	}
	if err := sd.rm.ApplyCommand("REGISTER", data); err != nil {
		return leaderAddr, fmt.Errorf("register voter before admission: %w", err)
	}
	// A concurrent membership change invalidates the captured configuration.
	// Failure leaves registration retryable; never remove a voter as rollback.
	if err := membership.AddVoterAtIndex(nodeID, addr, configurationIndex); err != nil {
		return leaderAddr, fmt.Errorf("admit registered voter: %w", err)
	}

	return leaderAddr, nil
}

func (sd *serviceDiscovery) RemoveNode(nodeID string) (string, error) {
	leaderAddr := sd.rm.GetLeaderAddress()

	if !sd.rm.IsLeader() {
		return leaderAddr, fmt.Errorf("not leader")
	}

	if err := sd.rm.RemoveServer(nodeID); err != nil {
		return leaderAddr, err
	}

	data, err := marshalBrokerDeregistration(sd.fsm.GetBroker(nodeID))
	if err != nil {
		util.Error("Failed to marshal payload: %v", err)
		return leaderAddr, fmt.Errorf("marshal payload: %w", err)
	}
	if err := sd.rm.ApplyCommand("DEREGISTER", data); err != nil {
		util.Error("DEREGISTER failed after RemoveServer. FSM contains stale node info: id=%s err=%v", nodeID, err)
		return leaderAddr, fmt.Errorf("DEREGISTER failed: %w", err)
	}

	return leaderAddr, nil
}

func (sd *serviceDiscovery) StartReconciler(ctx context.Context) {
	sd.reconcileMu.Lock()
	if sd.reconcileClosed || sd.reconcileDone != nil {
		sd.reconcileMu.Unlock()
		return
	}
	ctx, sd.reconcileCancel = context.WithCancel(ctx)
	done := make(chan struct{})
	sd.reconcileDone = done
	sd.reconcileMu.Unlock()
	ticker := time.NewTicker(time.Second)
	go func() {
		defer close(done)
		defer ticker.Stop()
		util.Debug("reconciler started for broker %s", sd.brokerID)

		for {
			select {
			case <-ticker.C:
				if sd.rm.IsLeader() {
					sd.ensureClientAddrs()
				}
				sd.Reconcile()
			case <-ctx.Done():
				util.Debug("reconciler stopping for broker %s due to context cancellation", sd.brokerID)
				return
			}
		}
	}()
}

func (sd *serviceDiscovery) StopReconciler() {
	sd.reconcileMu.Lock()
	sd.reconcileClosed = true
	if sd.reconcileCancel != nil {
		sd.reconcileCancel()
	}
	done := sd.reconcileDone
	sd.reconcileMu.Unlock()
	if done != nil {
		<-done
	}
}

// ensureClientAddrs re-registers self if ClientAddr is missing in FSM.
// Only called on the leader.
func (sd *serviceDiscovery) ensureClientAddrs() {
	if sd.fsm == nil || sd.clientAddr == "" {
		return
	}
	if self := sd.fsm.GetBroker(sd.brokerID); self != nil && self.ClientAddr == "" {
		if err := sd.Register(); err != nil {
			util.Debug("ensureClientAddrs: self re-register failed: %v", err)
		}
	}
}

// Raft exposes the term even when a loss and regain of leadership occur
// between ticks. Managers without term information rely on follower ticks.
func (sd *serviceDiscovery) leadership() (uint64, bool) {
	if source, ok := sd.rm.(interface{ LeaderTerm() (uint64, bool) }); ok {
		return source.LeaderTerm()
	}
	return 0, sd.rm.IsLeader()
}

func (sd *serviceDiscovery) Reconcile() {
	if sd.rm == nil || sd.fsm == nil {
		return
	}
	sd.livenessMu.Lock()
	term, leader := sd.leadership()
	if !leader {
		sd.leaderSince = time.Time{}
		sd.livenessMu.Unlock()
		return
	}
	if sd.leaderSince.IsZero() || sd.leaderTerm != term {
		sd.leaderTerm = term
		sd.leaderSince = time.Now()
		sd.lastSeen[sd.brokerID] = sd.leaderSince
	}
	sd.livenessMu.Unlock()
	future := sd.rm.GetConfiguration()
	if err := future.Error(); err != nil {
		util.Error("Failed to get Raft configuration: %v", err)
		return
	}
	raftServers := future.Configuration().Servers

	raftMap := make(map[string]string)
	for _, s := range raftServers {
		raftMap[string(s.ID)] = string(s.Address)
	}

	fsmBrokers := sd.fsm.GetBrokers()
	fsmMap := make(map[string]bool)

	for _, b := range fsmBrokers {
		fsmMap[b.ID] = true
		if b.Status == "active" && !sd.brokerAlive(b) {
			data, err := marshalBrokerDeregistration(&b)
			if err == nil {
				// Configuration reads can block across a re-election. Discard
				// the old term's expiry decision before proposing it to Raft.
				if current, leader := sd.leadership(); !leader || current != term {
					return
				}
				util.Warn("Broker %s heartbeat expired; marking inactive", b.ID)
				if err := sd.rm.ApplyCommand("DEREGISTER", data); err != nil {
					util.Error("Failed to mark broker %s inactive: %v", b.ID, err)
				}
			}
			continue
		}
		if _, exists := raftMap[b.ID]; !exists {
			util.Warn("Node %s found in FSM but missing in Raft. Cleaning up...", b.ID)
			data, err := marshalBrokerDeregistration(&b)
			if err != nil {
				util.Error("Failed to marshal payload: %v", err)
				continue
			}
			if err := sd.rm.ApplyCommand("DEREGISTER", data); err != nil {
				util.Error("Failed to apply DEREGISTER for node %s: %v", b.ID, err)
			} else {
				util.Info("Successfully removed stale node %s from FSM", b.ID)
			}
		}
	}

	for id, addr := range raftMap {
		if !fsmMap[id] {
			util.Warn("Node %s found in Raft but missing in FSM. Repairing...", id)
			broker := &fsm.BrokerInfo{
				ID:                           id,
				Addr:                         addr,
				Status:                       "active",
				LastSeen:                     time.Now(),
				TransactionCoordinatorShards: sd.transactionCoordinatorShardCount(),
			}
			if id == sd.brokerID && sd.clientAddr != "" {
				broker.ClientAddr = sd.clientAddr
			}
			data, err := json.Marshal(broker)
			if err != nil {
				util.Error("Failed to marshal broker info for node %s: %v", id, err)
				continue
			}
			if err := sd.rm.ApplyCommand("REGISTER", data); err != nil {
				util.Error("Failed to apply REGISTER repair for node %s: %v", id, err)
			} else {
				util.Info("Successfully repaired FSM for node %s", id)
			}
		}
	}
}

func (sd *serviceDiscovery) transactionCoordinatorShardCount() int {
	if sd.fsm == nil {
		return 0
	}
	return sd.fsm.ConfiguredTransactionCoordinatorShardCount()
}

func (sd *serviceDiscovery) brokerAlive(broker fsm.BrokerInfo) bool {
	if broker.ID == sd.brokerID {
		return true
	}
	sd.livenessMu.RLock()
	defer sd.livenessMu.RUnlock()
	if !sd.leaderSince.IsZero() && time.Since(sd.leaderSince) <= sd.heartbeatTimeout {
		return true
	}
	lastSeen, ok := sd.lastSeen[broker.ID]
	if ok && time.Since(lastSeen) <= sd.heartbeatTimeout {
		return true
	}
	// A registration is a durable liveness observation. Give its process one
	// heartbeat interval to establish the leader-local heartbeat session instead
	// of immediately overwriting a fresh active registration with an inactive
	// transition left over from the previous process lifetime.
	registrationAge := time.Since(broker.LastSeen)
	return !broker.LastSeen.IsZero() && registrationAge >= -sd.heartbeatTimeout && registrationAge <= sd.heartbeatTimeout
}

func marshalBrokerDeregistration(broker *fsm.BrokerInfo) ([]byte, error) {
	if broker == nil || broker.ID == "" {
		return nil, fmt.Errorf("broker deregistration requires current broker metadata")
	}
	payload := struct {
		ID               string `json:"id"`
		IncarnationID    string `json:"incarnation_id,omitempty"`
		IncarnationEpoch uint64 `json:"incarnation_epoch,omitempty"`
	}{
		ID:               broker.ID,
		IncarnationID:    broker.IncarnationID,
		IncarnationEpoch: broker.IncarnationEpoch,
	}
	return json.Marshal(payload)
}
