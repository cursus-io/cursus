package e2e_cluster

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cursus-io/cursus/pkg/wire"
	"github.com/cursus-io/cursus/test/e2e"
	"github.com/stretchr/testify/require"
)

// This is an opt-in whole-process experiment, not a microbenchmark. Baseline
// disables history maintenance in the same binary. Four groups and all topic
// partitions stay fixed. Initial seeding and maintenance have separate rows.
func TestConsumerHistoryWholeBrokerLadder(t *testing.T) {
	if os.Getenv("RUN_E2E_CONSUMER_HISTORY_MEASURE") != "1" {
		t.Skip("opt-in resource-intensive isolated history experiment")
	}
	require.NotZero(t, cleanupPortOffset())
	output := os.Getenv("CURSUS_HISTORY_MEASURE_OUTPUT")
	require.NotEmpty(t, output, "an explicit output JSONL path is required")
	file, err := os.OpenFile(output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	emit := func(row map[string]any) {
		require.NoError(t, json.NewEncoder(file).Encode(row))
		require.NoError(t, file.Sync())
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	require.NoError(t, err)
	diff, err := exec.Command("git", "diff", "--binary", "HEAD").Output()
	require.NoError(t, err)
	rollMS := 60000
	if value := os.Getenv("CURSUS_HISTORY_MEASURE_ROLL_MS"); value != "" {
		rollMS, err = strconv.Atoi(value)
		require.NoError(t, err)
		require.Positive(t, rollMS)
	}
	emit(map[string]any{"phase": "experiment", "source_head": strings.TrimSpace(string(head)), "source_clean": len(diff) == 0,
		"source_diff_sha256": fmt.Sprintf("%x", sha256.Sum256(diff)), "driver_go": runtime.Version(),
		"broker_cpus": 2, "broker_memory_bytes": 1 << 30, "trace": "strace -f --seccomp-bpf -e trace=fsync,fdatasync",
		"logical_groups": 4, "metadata_partitions": 4, "replication_factor": 3,
		"readiness_budget_seconds": 120,
		"segment_roll_ms":          rollMS, "segment_bytes": 65536, "index_bytes": 1 << 20, "maintenance_interval_ms": 1000})
	levels := []int{100, 1000, 10000}
	if value := os.Getenv("CURSUS_HISTORY_MEASURE_LEVELS"); value != "" {
		levels = nil
		for _, field := range strings.Split(value, ",") {
			n, err := strconv.Atoi(field)
			require.NoError(t, err)
			require.Positive(t, n)
			levels = append(levels, n)
		}
	}
	for _, history := range levels {
		t.Run(strconv.Itoa(history), func(t *testing.T) {
			t.Setenv("CURSUS_HISTORY_MEASURE_COMPACTION", "false")
			files := []string{composeFile, "docker-compose.consumer-history.yml", "docker-compose.history-measure.yml"}
			setup := time.Now()
			ctx := givenCleanupCluster(t, files...).WithClusterSize(3).WithTopic("history-measure").WithPartitions(1).WithAcks("all")
			defer ctx.Cleanup()
			defer historyMeasureCaptureFailure(t, fmt.Sprintf("%s.failure-%d", output, history))
			actions := ctx.WhenCluster().StartCluster()
			project, isolated := isolateCleanupCompose(t, "cursus-cleanup-e2e", files)
			compose := func(args ...string) {
				data, err := e2e.RunCompose(composeCommandArgs(project, isolated, args...)...).CombinedOutput()
				require.NoError(t, err, string(data))
			}
			ready := func(began time.Time, phase, variant, index string) {
				err := historyMeasureWaitReady(actions, began.Add(2*time.Minute))
				if err != nil {
					emit(map[string]any{"history": history, "phase": phase, "variant": variant, "index": index,
						"wall_seconds": time.Since(began).Seconds(), "error": err.Error()})
				}
				require.NoError(t, err)
			}
			emit(map[string]any{"history": history, "phase": "initial_cluster_setup", "wall_seconds": time.Since(setup).Seconds()})
			sendClusterTopicCommand(t, ctx.GetBrokerAddrs(), "CREATE topic=history-measure partitions=1 replication_factor=3")
			start := time.Now()
			var wg sync.WaitGroup
			var mu sync.Mutex
			var latencies []time.Duration
			retries := 0
			for group := 0; group < 4; group++ {
				name := fmt.Sprintf("history-measure-%d", group)
				client, generation, member := joinRecoveryGroup(t, ctx.GetBrokerAddrs(), "history-measure", name)
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer client.Close()
					var times []time.Duration
					attempts := 0
					for revision := 1; revision <= history; revision++ {
						began := time.Now()
						attempts += consumerHistoryCommand(t, client, fmt.Sprintf("COMMIT_OFFSET topic=history-measure partition=0 group=%s offset=%d generation=%d member=%s", name, revision, generation, member))
						times = append(times, time.Since(began))
						if group == 0 && revision%1000 == 0 {
							t.Logf("seed history=%d group=%s acknowledged=%d", history, name, revision)
						}
						if revision%5 == 0 {
							consumerHistoryCommand(t, client, fmt.Sprintf("HEARTBEAT topic=history-measure group=%s generation=%d member=%s", name, generation, member))
						}
					}
					require.Equal(t, uint64(history), fetchCommittedOffset(t, client, "history-measure", name))
					consumerHistoryCommand(t, client, fmt.Sprintf("LEAVE_GROUP topic=history-measure group=%s generation=%d member=%s", name, generation, member))
					mu.Lock()
					latencies = append(latencies, times...)
					retries += attempts
					mu.Unlock()
				}()
			}
			wg.Wait()
			slices.Sort(latencies)
			require.Len(t, latencies, 4*history)
			emit(map[string]any{"history": history, "phase": "seed", "wall_seconds": time.Since(start).Seconds(), "acknowledged_commits": len(latencies), "commit_p50_ms": float64(latencies[len(latencies)/2]) / float64(time.Millisecond), "commit_p95_ms": float64(latencies[len(latencies)*95/100]) / float64(time.Millisecond), "commit_max_ms": float64(latencies[len(latencies)-1]) / float64(time.Millisecond), "availability_retries": retries, "resources": historyMeasureResources(t)})
			exact := func(addrs []string) {
				client := e2e.NewBrokerClient(addrs)
				defer client.Close()
				require.NoError(t, eventually(t, "exact offsets after whole broker recovery", 2*time.Minute, func() (bool, string, error) {
					for group := 0; group < 4; group++ {
						value, err := client.FetchCommittedOffset("history-measure", 0, fmt.Sprintf("history-measure-%d", group))
						if err != nil {
							return false, fmt.Sprint(err), nil
						}
						if value != uint64(history) {
							return false, "committed offset changed", fmt.Errorf("group=%d got=%d want=%d", group, value, history)
						}
					}
					return true, "exact committed offsets", nil
				}))
			}
			for _, variant := range []string{"baseline", "compacted"} {
				if variant == "compacted" {
					before := historyMeasureResources(t)
					t.Setenv("CURSUS_HISTORY_MEASURE_COMPACTION", "true")
					began := time.Now()
					compose("up", "-d", "--no-build", "--force-recreate")
					ready(began, "maintenance_including_recreate", variant, "")
					stopProbe := historyMeasureReadProbe(t, ctx.GetBrokerAddrs(), uint64(history))
					sweepErr := eventually(t, "history sweep on every replica", 5*time.Minute, func() (bool, string, error) {
						for node := 1; node <= 3; node++ {
							count, err := consumerHistoryRemoved(node)
							if err != nil {
								return false, "metrics", err
							}
							if count < float64(history*3) {
								return false, fmt.Sprintf("node=%d removed=%v", node, count), nil
							}
							// A percentage reduction alone still permits history-linear
							// retained bytes. Require a history-independent bound: four
							// 64 KiB active tails plus 64 KiB for fixed state witnesses.
							data := historyMeasureDocker(t, "exec", cleanupContainerName(node), "python3", "/app/history_measure.py", "retained-bytes")
							retained, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
							if err != nil {
								return false, "retained bytes", err
							}
							if retained > 5*65536 {
								return false, fmt.Sprintf("node=%d retained=%d exceeds fixed bound", node, retained), nil
							}
						}
						return true, "compacted", nil
					})
					if sweepErr == nil {
						exact(ctx.GetBrokerAddrs())
					}
					probe := stopProbe()
					row := map[string]any{"history": history, "variant": variant, "phase": "maintenance_including_recreate", "wall_seconds": time.Since(began).Seconds(), "fetch_probe_after_ready": probe, "before": before, "after": historyMeasureResources(t), "metrics": historyMeasureMetrics(t)}
					if sweepErr != nil {
						row["error"] = sweepErr.Error()
					}
					emit(row)
					require.NoError(t, sweepErr)
					// Measure recovery from the compacted volumes with maintenance
					// paused. A sweep after the cold restart can invalidate the
					// freshly built index before the following warm restart.
					t.Setenv("CURSUS_HISTORY_MEASURE_COMPACTION", "false")
					began = time.Now()
					compose("up", "-d", "--no-build", "--force-recreate")
					ready(began, "pause_history_maintenance", variant, "")
					waitForStableFullISRAndZeroUnderReplicated(t, ctx, "pause history maintenance")
					exact(ctx.GetBrokerAddrs())
				}
				for _, mode := range []string{"absent", "valid", "corrupt", "old"} {
					compose("stop")
					cache := "cold"
					if mode == "valid" {
						cache = "warm"
					}
					for node := 1; node <= 3; node++ {
						historyMeasureOffline(t, node, mode, cache)
					}
					began := time.Now()
					compose("start")
					ready(began, "whole_cluster_start", variant, mode)
					waitForStableFullISRAndZeroUnderReplicated(t, ctx, "whole history restart")
					exact(ctx.GetBrokerAddrs())
					wall := time.Since(began).Seconds()
					observed := historyMeasureMetrics(t)
					for node, values := range observed {
						unit := "cache_misses"
						if mode == "valid" {
							unit = "cache_hits"
						}
						require.Positive(t, values[fmt.Sprintf(`cursus_recovery_work_total{stage="consumer_index",unit="%s"}`, unit)], "node=%d mode=%s must actually exercise the requested cache path", node, mode)
					}
					emit(map[string]any{"history": history, "variant": variant, "phase": "whole_cluster_start", "index": mode, "page_cache": cache, "wall_seconds": wall, "resources": historyMeasureResources(t), "metrics": observed})
				}
				// Interrupt startup, then restart again. There is no readiness wait before
				// kill, but this experiment alone cannot prove the exact replay phase.
				compose("stop")
				for node := 1; node <= 3; node++ {
					historyMeasureOffline(t, node, "absent", "cold")
				}
				began := time.Now()
				compose("start")
				compose("kill", "-s", "SIGKILL")
				compose("start")
				ready(began, "interrupted_start_then_restart", variant, "")
				exact(ctx.GetBrokerAddrs())
				emit(map[string]any{"history": history, "variant": variant, "phase": "interrupted_start_then_restart", "wall_seconds": time.Since(began).Seconds(), "resources_last_process_only": historyMeasureResources(t), "metrics": historyMeasureMetrics(t)})
				oldID := findGroupCoordinator(t, 1, "history-measure-0")
				oldNode := coordinatorNode(t, oldID)
				before := historyMeasureResources(t)
				beforeMetrics := historyMeasureMetrics(t)
				began = time.Now()
				historyMeasureDocker(t, "stop", cleanupContainerName(oldNode))
				survivors := survivorNodes(oldNode)
				require.NoError(t, eventually(t, "history coordinator move", clusterReadyTimeout, func() (bool, string, error) {
					for _, node := range survivors {
						id, err := findGroupCoordinatorFrom(node, "history-measure-0")
						if err != nil || id == oldID {
							return false, fmt.Sprintf("node=%d owner=%s err=%v", node, id, err), nil
						}
					}
					return true, "new owner", nil
				}))
				exact(clusterBrokerAddrsForNodes(survivors))
				emit(map[string]any{"history": history, "variant": variant, "phase": "coordinator_failover", "wall_seconds": time.Since(began).Seconds(), "stopped_node": oldNode, "before": before, "before_metrics": beforeMetrics, "after_survivors": historyMeasureResourcesFor(t, survivors), "metrics_survivors": historyMeasureMetricsFor(t, survivors)})
				returnStart := time.Now()
				historyMeasureDocker(t, "start", cleanupContainerName(oldNode))
				ready(returnStart, "failover_node_return", variant, "")
				waitForStableFullISRAndZeroUnderReplicated(t, ctx, "history failover return")
			}
		})
		if t.Failed() {
			return
		} // Do not seed larger histories after a failed level.
	}
}

// historyMeasureCaptureFailure preserves process state and complete logs before
// cleanup, including OOM/exit evidence when startup never opens its listener.
func historyMeasureCaptureFailure(t *testing.T, prefix string) {
	t.Helper()
	if !t.Failed() {
		return
	}
	for node := 1; node <= 3; node++ {
		container := cleanupContainerName(node)
		for _, probe := range []struct {
			suffix string
			args   []string
		}{
			{"log", []string{"logs", "--timestamps", container}},
			{"state.json", []string{"inspect", "--format", "{{json .State}}", container}},
			{"ports.json", []string{"inspect", "--format", "{{json .NetworkSettings.Ports}}", container}},
			{"exit.tar", []string{"cp", container + ":/tmp/history-exit.json", "-"}},
		} {
			file, err := os.Create(fmt.Sprintf("%s-broker-%d.%s", prefix, node, probe.suffix))
			if err != nil {
				t.Logf("history failure evidence: %v", err)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			cmd := exec.CommandContext(ctx, "docker", probe.args...)
			cmd.Stdout, cmd.Stderr = file, file
			if err := cmd.Run(); err != nil {
				t.Logf("history failure probe %v: %v", probe.args, err)
			}
			cancel()
			if err := file.Close(); err != nil {
				t.Logf("history failure evidence close: %v", err)
			}
		}
	}
}

// A shared deadline makes the experiment independent of which broker is slowest.
// The ordinary per-node 30 s helper can admit a 50 s cluster start when earlier
// nodes consume the wait, then reject an equally slow restart when they recover
// quickly. Keep all waiting in the reported timer and keep the budget bounded.
func historyMeasureWaitReady(actions *ClusterActions, deadline time.Time) error {
	for node, address := range clusterHealthCheckAddrs(actions.ctx.clusterSize) {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("whole history readiness deadline exceeded before node %d", node+1)
		}
		if err := actions.waitForNodeHealthWithin(node+1, address, remaining); err != nil {
			return err
		}
	}
	return nil
}

func historyMeasureDocker(t *testing.T, args ...string) []byte {
	t.Helper()
	data, err := exec.Command("docker", args...).CombinedOutput()
	require.NoError(t, err, string(data))
	return data
}

// Observe ordinary offset reads during maintenance without changing the seeded
// revisions. Every completed call (including SDK retries) contributes latency;
// returned errors are counted separately and never disguised as successful reads.
func historyMeasureReadProbe(t *testing.T, addrs []string, expected uint64) func() map[string]any {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	var once sync.Once
	result := map[string]any{}
	var wrongOffset error
	go func() {
		defer close(done)
		client := e2e.NewBrokerClient(addrs)
		defer client.Close()
		var durations []time.Duration
		failures := map[string]int{}
		success := 0
		for {
			select {
			case <-stop:
				slices.Sort(durations)
				result["calls"], result["successes"], result["returned_errors"] = len(durations), success, failures
				if len(durations) > 0 {
					result["p50_ms"] = float64(durations[len(durations)/2]) / float64(time.Millisecond)
					result["p95_ms"] = float64(durations[len(durations)*95/100]) / float64(time.Millisecond)
					result["max_ms"] = float64(durations[len(durations)-1]) / float64(time.Millisecond)
				}
				return
			default:
			}
			start := time.Now()
			value, err := client.FetchCommittedOffset("history-measure", 0, "history-measure-0")
			durations = append(durations, time.Since(start))
			if err != nil {
				code := "transport_or_client"
				var broker *wire.BrokerError
				if errors.As(err, &broker) {
					code = broker.Code
				}
				failures[code]++
			} else if value != expected {
				wrongOffset = fmt.Errorf("maintenance fetch got=%d want=%d", value, expected)
			} else {
				success++
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	finish := func() map[string]any {
		once.Do(func() { close(stop) })
		<-done
		require.NoError(t, wrongOffset)
		return result
	}
	t.Cleanup(func() { finish() })
	return finish
}

func historyMeasureOffline(t *testing.T, node int, mode, cache string) {
	t.Helper()
	name := cleanupContainerName(node)
	project := fmt.Sprintf("cursus-truncate-%d-e2e", cleanupPortOffset())
	label := strings.TrimSpace(string(historyMeasureDocker(t, "inspect", "--format", `{{index .Config.Labels "com.docker.compose.project"}}`, name)))
	require.Equal(t, project, label, "offline changes are restricted to this fixture")
	running := strings.TrimSpace(string(historyMeasureDocker(t, "inspect", "--format", "{{.State.Running}}", name)))
	require.Equal(t, "false", running, "offline changes require a stopped broker container")
	image := strings.TrimSpace(string(historyMeasureDocker(t, "inspect", "--format", "{{.Image}}", name)))
	historyMeasureDocker(t, "run", "--rm", "--network", "none", "--pull", "never", "--volumes-from", name, "--entrypoint", "python3", image, "/app/history_measure.py", "offline", mode, cache)
}
func historyMeasureResources(t *testing.T) map[int]map[string]float64 {
	return historyMeasureResourcesFor(t, []int{1, 2, 3})
}
func historyMeasureResourcesFor(t *testing.T, nodes []int) map[int]map[string]float64 {
	out := map[int]map[string]float64{}
	for _, node := range nodes {
		data := historyMeasureDocker(t, "exec", cleanupContainerName(node), "python3", "/app/history_measure.py", "sample")
		var values map[string]float64
		require.NoError(t, json.Unmarshal(data, &values))
		out[node] = values
	}
	return out
}
func historyMeasureMetrics(t *testing.T) map[int]map[string]float64 {
	return historyMeasureMetricsFor(t, []int{1, 2, 3})
}
func historyMeasureMetricsFor(t *testing.T, nodes []int) map[int]map[string]float64 {
	out := map[int]map[string]float64{}
	for _, node := range nodes {
		client := http.Client{Timeout: 5 * time.Second}
		var response *http.Response
		var err error
		for attempt := 0; attempt < 3; attempt++ {
			response, err = client.Get(fmt.Sprintf("http://localhost:%d/metrics", baseExporterPort+clusterPortShift()+node))
			if err == nil {
				break
			}
		}
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		values := map[string]float64{}
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				continue
			}
			key := fields[0]
			if strings.HasPrefix(key, "cursus_recovery_work_total") || strings.HasPrefix(key, "cursus_consumer_history_") || strings.HasPrefix(key, "cursus_consumer_metadata_") {
				value, err := strconv.ParseFloat(fields[1], 64)
				require.NoError(t, err)
				values[key] = value
			}
		}
		out[node] = values
	}
	return out
}
