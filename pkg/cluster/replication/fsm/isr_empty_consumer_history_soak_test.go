package fsm

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/pkg/disk"
	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/require"
)

const soakTopic = "soak-orders"
const soakProducers = 4

type soakPartition struct {
	Key    string   `json:"key"`
	Leader string   `json:"leader"`
	Epoch  int      `json:"leader_epoch"`
	ISR    []string `json:"isr"`
	HWM    uint64   `json:"committed_hwm"`
}

type soakLedger struct {
	Published []uint64          `json:"published"`
	Offsets   map[string]uint64 `json:"offsets"`
	Cut       map[string]uint64 `json:"cut"`
}

func soakStatus(client *e2e.BrokerClient) (map[string]soakPartition, error) {
	response, err := client.SendCommand("admin", "CLUSTER_STATUS", 5*time.Second)
	if err != nil {
		return nil, err
	}
	var status struct {
		Partitions []soakPartition `json:"partitions"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(response, "OK cluster=")), &status); err != nil {
		return nil, err
	}
	result := make(map[string]soakPartition, len(status.Partitions))
	for _, p := range status.Partitions {
		result[p.Key] = p
	}
	return result, nil
}

// Parse the leader-election result returned by the Raft owner. A successful
// but unchanged response does not establish that a requested move happened.
func soakElectionEpoch(response, target string, before int) (int, bool) {
	fields := make(map[string]string)
	for _, field := range strings.Fields(response) {
		if key, value, ok := strings.Cut(field, "="); ok {
			fields[key] = value
		}
	}
	epoch, err := strconv.Atoi(fields["leader_epoch"])
	return epoch, strings.HasPrefix(response, "OK ") && err == nil && fields["leader"] == target && fields["changed"] == "true" && epoch > before
}

func TestSoakElectionResultRequiresActualNewLeader(t *testing.T) {
	for _, tc := range []struct {
		response string
		want     bool
	}{
		{"OK topic=orders partition=0 previous_leader=old leader=new leader_epoch=8 changed=true", true},
		{"OK topic=orders partition=0 previous_leader=new leader=new leader_epoch=8 changed=false", false},
		{"OK topic=orders partition=0 previous_leader=old leader=other leader_epoch=8 changed=true", false},
		{"OK topic=orders partition=0 previous_leader=old leader=new leader_epoch=7 changed=true", false},
	} {
		_, got := soakElectionEpoch(tc.response, "new", 7)
		require.Equal(t, tc.want, got, tc.response)
	}
}

func soakGroup(partition int) string {
	for i := 0; ; i++ {
		group := fmt.Sprintf("soak-group-%d-%d", partition, i)
		p, err := consumerRoutePartition(group, 4)
		if err == nil && p == partition {
			return group
		}
	}
}

func soakPayload(producer int, sequence uint64) string {
	return fmt.Sprintf("soak-%d-%d-%s", producer, sequence, strings.Repeat("x", 512))
}

type soakWorker struct {
	count     uint64
	errors    int
	latencies []time.Duration
}

func (w *soakWorker) observe(t *testing.T, operation string, started time.Time, err error) {
	w.latencies = append(w.latencies, time.Since(started))
	if err == nil {
		w.count++
		return
	}
	w.errors++
	if w.errors <= 5 {
		var brokerErr *wire.BrokerError
		if errors.As(err, &brokerErr) {
			t.Logf("PROCESS_SOAK_ERROR operation=%s code=%s retryable=%t reason=%q", operation, brokerErr.Code, brokerErr.Retryable, brokerErr.Fields["reason"])
		} else {
			t.Logf("PROCESS_SOAK_ERROR operation=%s error=%v", operation, err)
		}
	}
}

func soakLatency(values []time.Duration) (time.Duration, time.Duration) {
	if len(values) == 0 {
		return 0, 0
	}
	slices.Sort(values)
	return values[(len(values)-1)*95/100], values[len(values)-1]
}

// Overlap durable foreground requests, certified compaction and elections to
// existing ISR members. Keep exact idempotent requests and report every
// terminal client error, even if a subsequent retry preserves the record.
func TestConsumerEmptyISRProcessSustained(t *testing.T) {
	raw := os.Getenv("CURSUS_PROCESS_SOAK_SECONDS")
	if raw == "" {
		t.Skip("requires isolated process cluster")
	}
	seconds, err := strconv.Atoi(raw)
	require.NoError(t, err)
	require.GreaterOrEqual(t, seconds, 60)
	addrs := processFixtureAddresses()
	control := e2e.NewBrokerClient(addrs)
	defer control.Close()
	response, err := control.SendCommand("admin", "CREATE topic="+soakTopic+" partitions=1 replication_factor=3 min_in_sync_replicas=2 idempotent=true", 10*time.Second)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(response, "OK"), response)
	var initial map[string]soakPartition
	require.Eventually(t, func() bool {
		initial, err = soakStatus(control)
		if err != nil || len(initial) != 6 {
			return false
		}
		for _, p := range initial {
			if len(p.ISR) != 3 {
				return false
			}
		}
		return true
	}, time.Minute, 250*time.Millisecond)
	type member struct {
		client          *e2e.BrokerClient
		name, id        string
		generation      int
		offset          uint64
		maxHeartbeatGap time.Duration
	}
	members := make([]member, 2)
	for i := range members {
		m := &members[i]
		m.client, m.name = e2e.NewBrokerClient(addrs), soakGroup(i+2)
		defer m.client.Close()
		m.generation, m.id, err = m.client.JoinGroup(soakTopic, m.name)
		require.NoError(t, err)
		_, err = m.client.SyncGroup(soakTopic, m.name, m.generation, m.id)
		require.NoError(t, err)
	}
	httpClient := &http.Client{Timeout: 3 * time.Second}
	startCost, err := processSteadyCost(httpClient)
	require.NoError(t, err)
	response, err = control.SendCommand("admin", "LIST_CLUSTER", 5*time.Second)
	require.NoError(t, err)
	var brokers []*BrokerInfo
	require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(response, "OK brokers=")), &brokers))
	require.Len(t, brokers, 3)
	var produced, committed atomic.Uint64
	var writers [soakProducers]soakWorker
	var consumers [2]soakWorker
	var heartbeats soakWorker
	var elections, electionErrors int
	started := time.Now()
	deadline := started.Add(time.Duration(seconds) * time.Second)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			client := e2e.NewBrokerClient(addrs)
			defer client.Close()
			for time.Now().Before(deadline) {
				seq := writers[i].count + 1
				begin := time.Now()
				err := client.PublishIdempotentToPartition(soakTopic, fmt.Sprintf("soak-producer-%d", i), 0, seq, 1, soakPayload(i, seq), "all", true)
				writers[i].observe(t, "publish", begin, err)
				if err == nil {
					produced.Add(1)
				} else {
					time.Sleep(100 * time.Millisecond)
				}
			}
		})
	}
	for i := range members {
		wg.Go(func() {
			m := &members[i]
			nextHeartbeat := time.Now()
			lastHeartbeat := nextHeartbeat
			for time.Now().Before(deadline) {
				if time.Now().After(nextHeartbeat) {
					if err := m.client.SendHeartbeat(); err != nil {
						consumers[i].errors++
						if consumers[i].errors <= 5 {
							t.Logf("PROCESS_SOAK_ERROR operation=group-heartbeat error=%v", err)
						}
					} else {
						now := time.Now()
						m.maxHeartbeatGap = max(m.maxHeartbeatGap, now.Sub(lastHeartbeat))
						lastHeartbeat = now
					}
					nextHeartbeat = time.Now().Add(5 * time.Second)
				}
				offset := produced.Load()
				if offset > m.offset {
					begin := time.Now()
					err := m.client.CommitOffset(soakTopic, 0, m.name, offset)
					consumers[i].observe(t, "commit", begin, err)
					if err == nil {
						m.offset = offset
						committed.Add(1)
					}
				}
				time.Sleep(100 * time.Millisecond)
			}
			m.maxHeartbeatGap = max(m.maxHeartbeatGap, time.Since(lastHeartbeat))
		})
	}
	wg.Go(func() {
		for time.Now().Before(deadline) {
			begin := time.Now()
			var err error
			for i := 1; i <= 3; i++ {
				if err = processSteadyHeartbeat(fmt.Sprintf("broker-%d:8000", i), brokers[0]); err != nil {
					break
				}
			}
			heartbeats.observe(t, "cluster-heartbeat", begin, err)
			time.Sleep(250 * time.Millisecond)
		}
	})
	wg.Go(func() {
		move := e2e.NewBrokerClient(addrs)
		defer move.Close()
		keys := []string{"__consumer_offsets-2", "__consumer_offsets-3", soakTopic + "-0"}
		for round := 0; ; round++ {
			scheduled := started.Add(time.Duration(round+1) * 30 * time.Second)
			if !scheduled.Before(deadline) {
				return
			}
			time.Sleep(time.Until(scheduled))
			status, err := soakStatus(move)
			key := keys[round%len(keys)]
			p := status[key]
			if err != nil || len(p.ISR) != 3 {
				electionErrors++
				t.Logf("PROCESS_SOAK_ELECTION skipped key=%s err=%v", key, err)
				continue
			}
			target := ""
			for _, replica := range p.ISR {
				if replica != p.Leader {
					target = replica
					break
				}
			}
			if target == "" {
				electionErrors++
				continue
			}
			topicName, partition := config.ConsumerOffsetsTopicName, 2+round%len(keys)
			if key == soakTopic+"-0" {
				topicName, partition = soakTopic, 0
			}
			response, err := move.SendCommand("admin", fmt.Sprintf("ELECT_LEADER topic=%s partition=%d broker=%s", topicName, partition, target), 5*time.Second)
			if err != nil || !strings.HasPrefix(response, "OK") {
				electionErrors++
				t.Logf("PROCESS_SOAK_ELECTION rejected key=%s err=%v response=%s", key, err, response)
				continue
			}
			// ELECT_LEADER returns the applied Raft result. The subsequent
			// read may reach a follower before it has applied that entry.
			// Verify the actual target and new epoch, then observe that
			// committed epoch (or a later one) without accepting HWM loss.
			electedEpoch, valid := soakElectionEpoch(response, target, p.Epoch)
			if !valid {
				electionErrors++
				t.Logf("PROCESS_SOAK_ELECTION invalid_result key=%s response=%s", key, response)
				continue
			}
			confirmed := false
			var observed soakPartition
			for until := time.Now().Add(5 * time.Second); time.Now().Before(until); {
				moved, err := soakStatus(move)
				observed = moved[key]
				if err == nil && observed.HWM >= p.HWM &&
					(observed.Epoch > electedEpoch || observed.Epoch == electedEpoch && observed.Leader == target) {
					confirmed = true
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if !confirmed {
				electionErrors++
				t.Logf("PROCESS_SOAK_ELECTION unconfirmed key=%s elected_epoch=%d observed=%s/%d", key, electedEpoch, observed.Leader, observed.Epoch)
				continue
			}
			elections++
			t.Logf("PROCESS_SOAK_ELECTION key=%s from=%s target=%s epoch=%d observed_epoch=%d published=%d", key, p.Leader, target, electedEpoch, observed.Epoch, produced.Load())
		}
	})
	peak := startCost
	for time.Now().Before(deadline) {
		time.Sleep(min(5*time.Second, time.Until(deadline)))
		sample, err := processSteadyCost(httpClient)
		if err != nil {
			t.Logf("PROCESS_SOAK_SAMPLE error=%v", err)
			continue
		}
		peak.rss, peak.heap = max(peak.rss, sample.rss), max(peak.heap, sample.heap)
		t.Logf("PROCESS_SOAK_WINDOW elapsed=%s publishes=%d commits=%d cpu=%.2f source_records=%.0f removed_records=%.0f rss=%.0f heap=%.0f", time.Since(started), produced.Load(), committed.Load(), sample.cpu-startCost.cpu, sample.records-startCost.records, sample.removed-startCost.removed, peak.rss, peak.heap)
	}
	wg.Wait()
	elapsed := time.Since(started)
	endCost, err := processSteadyCost(httpClient)
	require.NoError(t, err)
	peak.rss, peak.heap = max(peak.rss, endCost.rss), max(peak.heap, endCost.heap)
	ledger := soakLedger{Published: make([]uint64, soakProducers), Offsets: make(map[string]uint64), Cut: make(map[string]uint64)}
	var pubTimes, commitTimes []time.Duration
	var requestErrors int
	for i, w := range writers {
		ledger.Published[i] = w.count
		pubTimes = append(pubTimes, w.latencies...)
		requestErrors += w.errors
	}
	for _, w := range consumers {
		commitTimes = append(commitTimes, w.latencies...)
		requestErrors += w.errors
	}
	pub95, pubMax := soakLatency(pubTimes)
	commit95, commitMax := soakLatency(commitTimes)
	hb95, hbMax := soakLatency(heartbeats.latencies)
	t.Logf("PROCESS_SOAK_RESULT elapsed=%s publishes=%d commits=%d publish_per_sec=%.2f commit_per_sec=%.2f cpu=%.2f rss=%.0f heap=%.0f source_records=%.0f source_payload=%.0f removed_records=%.0f publish_p95=%s publish_max=%s commit_p95=%s commit_max=%s heartbeat_p95=%s heartbeat_max=%s heartbeat_errors=%d request_errors=%d elections=%d election_errors=%d", elapsed, produced.Load(), committed.Load(), float64(produced.Load())/elapsed.Seconds(), float64(committed.Load())/elapsed.Seconds(), endCost.cpu-startCost.cpu, peak.rss, peak.heap, endCost.records-startCost.records, endCost.payload-startCost.payload, endCost.removed-startCost.removed, pub95, pubMax, commit95, commitMax, hb95, hbMax, heartbeats.errors, requestErrors, elections, electionErrors)
	for i := range members {
		m := &members[i]
		t.Logf("PROCESS_SOAK_MEMBER group=%s offset=%d max_heartbeat_gap=%s", m.name, m.offset, m.maxHeartbeatGap)
		require.Positive(t, m.offset)
		require.Less(t, m.maxHeartbeatGap, 30*time.Second)
		got, err := m.client.FetchCommittedOffset(soakTopic, 0, m.name)
		require.NoError(t, err)
		require.Equal(t, m.offset, got)
		_, err = m.client.SyncGroup(soakTopic, m.name, m.generation, m.id)
		require.NoError(t, err)
		_, err = m.client.SendCommand("admin", fmt.Sprintf("LEAVE_GROUP topic=%s group=%s member=%s generation=%d", soakTopic, m.name, m.id, m.generation), 5*time.Second)
		require.NoError(t, err)
		ledger.Offsets[m.name] = m.offset
	}
	require.Eventually(t, func() bool {
		status, err := soakStatus(control)
		if err != nil || status[soakTopic+"-0"].HWM != produced.Load() {
			return false
		}
		for key, p := range status {
			if len(p.ISR) != 3 || p.HWM < initial[key].HWM {
				return false
			}
		}
		for key, p := range status {
			ledger.Cut[key] = p.HWM
		}
		return len(ledger.Cut) == len(initial)
	}, 2*time.Minute, 250*time.Millisecond)
	encoded, err := json.Marshal(ledger)
	require.NoError(t, err)
	t.Logf("PROCESS_SOAK_LEDGER=%s", encoded)
	for _, count := range ledger.Published {
		require.Positive(t, count, "all producers must make progress")
	}
	require.Positive(t, endCost.records-startCost.records, "actual history certification required")
	require.Positive(t, endCost.removed-startCost.removed, "actual durable compaction required")
	require.GreaterOrEqual(t, elections, 2, "at least two elections required")
	require.Zero(t, electionErrors, "all scheduled clean elections must apply")
	require.Zero(t, requestErrors, "foreground terminal errors")
	require.Zero(t, heartbeats.errors, "cluster heartbeat errors")
	require.Less(t, hbMax, time.Second)
}

func readSoakLedger(t *testing.T) soakLedger {
	t.Helper()
	var ledger soakLedger
	require.NoError(t, json.Unmarshal([]byte(os.Getenv("CURSUS_PROCESS_SOAK_LEDGER")), &ledger))
	require.Len(t, ledger.Published, soakProducers)
	require.Len(t, ledger.Offsets, 2)
	require.NotEmpty(t, ledger.Cut)
	return ledger
}

func TestVerifyConsumerEmptyISRProcessSustainedRestart(t *testing.T) {
	if os.Getenv("CURSUS_PROCESS_SOAK_VERIFY") != "restart" {
		t.Skip("requires restarted isolated fixture")
	}
	ledger := readSoakLedger(t)
	client := e2e.NewBrokerClient(processFixtureAddresses())
	defer client.Close()
	require.Eventually(t, func() bool {
		status, err := soakStatus(client)
		if err != nil || len(status) != len(ledger.Cut) {
			return false
		}
		for key, cut := range ledger.Cut {
			p := status[key]
			if p.HWM != cut || len(p.ISR) != 3 {
				return false
			}
		}
		return true
	}, 5*time.Minute, 250*time.Millisecond)
	for group, offset := range ledger.Offsets {
		got, err := client.FetchCommittedOffset(soakTopic, 0, group)
		require.NoError(t, err)
		require.Equal(t, offset, got)
	}
	for _, partition := range []int{2, 3} {
		for group, expected := range map[string]uint64{fmt.Sprintf("group-%d", partition): processFixtureEnds()[partition] - 1, fmt.Sprintf("transactional-%d", partition): 42} {
			got, err := client.FetchCommittedOffset("orders", 0, group)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		}
		_, err := client.GetConsumerGroupStatus(fmt.Sprintf("deleted-%d", partition))
		var rejected *wire.BrokerError
		require.ErrorAs(t, err, &rejected)
		require.Contains(t, rejected.Fields["reason"], "not found")
	}
}

func TestVerifyConsumerEmptyISRProcessSustainedStorage(t *testing.T) {
	if os.Getenv("CURSUS_PROCESS_SOAK_VERIFY") != "storage" {
		t.Skip("requires stopped isolated fixture")
	}
	ledger := readSoakLedger(t)
	digests := make(map[int]string)
	for i := 1; i <= 3; i++ {
		cfg := config.DefaultConfig()
		cfg.LogDir = fmt.Sprintf("/fixture/broker-%d", i)
		dm := disk.NewDiskManager(cfg)
		for _, partition := range []int{0, 1, 2, 3} {
			storage, err := dm.GetHandlerWithPolicy(config.ConsumerOffsetsTopicName, partition, config.CleanupPolicyCompact, 0, 0)
			require.NoError(t, err)
			handler := storage.(*disk.DiskHandler)
			original := processFixtureEnds()[partition]
			_, hashes := consumerEmptyISRRecords(t, partition, original, false)
			got, _, err := handler.ConsumerHistoryPrefixDigest(t.Context(), 0, original)
			require.NoError(t, err)
			require.Equal(t, consumerEmptyISRExpectedHistory(t, hashes), got)
			got, _, err = handler.ConsumerHistoryPrefixDigest(t.Context(), 0, ledger.Cut[fmt.Sprintf("__consumer_offsets-%d", partition)])
			require.NoError(t, err)
			if expected, ok := digests[partition]; ok {
				require.Equal(t, expected, got)
			} else {
				digests[partition] = got
			}
		}
		storage, err := dm.GetHandler(soakTopic, 0)
		require.NoError(t, err)
		handler := storage.(*disk.DiskHandler)
		end := ledger.Cut[soakTopic+"-0"]
		var next uint64
		seen := make([]uint64, soakProducers)
		for next < end {
			page, err := handler.ReadRetainedPage(t.Context(), next, end, 256, 1<<20)
			require.NoError(t, err)
			require.Greater(t, page.EndOffset, next)
			for _, message := range page.Messages {
				var producer int
				_, err := fmt.Sscanf(message.ProducerID, "soak-producer-%d", &producer)
				require.NoError(t, err)
				require.GreaterOrEqual(t, producer, 0)
				require.Less(t, producer, len(seen))
				seen[producer]++
				require.Equal(t, seen[producer], message.SeqNum)
				require.Equal(t, soakPayload(producer, message.SeqNum), message.Payload)
			}
			next = page.EndOffset
		}
		require.Equal(t, ledger.Published, seen)
		dm.CloseAllHandlers()
	}
}
