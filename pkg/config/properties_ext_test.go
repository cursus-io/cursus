package config_test

import (
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/cursus-io/cursus/pkg/config"
	"github.com/cursus-io/cursus/util"
)

func TestDefaultConfig(t *testing.T) {
	cfg := config.DefaultConfig()
	if cfg.BrokerPort != 9000 {
		t.Errorf("Expected default BrokerPort 9000, got %d", cfg.BrokerPort)
	}
	if cfg.LogLevel != util.LogLevelInfo {
		t.Errorf("Expected default LogLevel Info, got %v", cfg.LogLevel)
	}
	if cfg.RaftSnapshotIntervalMS != 120000 {
		t.Errorf("Expected default RaftSnapshotIntervalMS 120000, got %d", cfg.RaftSnapshotIntervalMS)
	}
	if cfg.RaftSnapshotThreshold != 8192 {
		t.Errorf("Expected default RaftSnapshotThreshold 8192, got %d", cfg.RaftSnapshotThreshold)
	}
	if cfg.RaftTrailingLogs != 10240 {
		t.Errorf("Expected default RaftTrailingLogs 10240, got %d", cfg.RaftTrailingLogs)
	}
	if cfg.BootstrapSoleVoter {
		t.Error("Expected BootstrapSoleVoter to default to false")
	}
	if !cfg.LeaderRebalanceEnabled || cfg.LeaderRebalanceIntervalMS != 30000 || cfg.LeaderRebalanceMaxMovesPerCycle != 8 {
		t.Errorf("unexpected leader rebalance defaults: enabled=%t interval=%d max_moves=%d", cfg.LeaderRebalanceEnabled, cfg.LeaderRebalanceIntervalMS, cfg.LeaderRebalanceMaxMovesPerCycle)
	}
	if cfg.TransactionCoordinatorShards != 50 {
		t.Errorf("Expected default TransactionCoordinatorShards 50, got %d", cfg.TransactionCoordinatorShards)
	}
	if cfg.TransactionRecoveryBatchSize != 256 {
		t.Errorf("Expected default TransactionRecoveryBatchSize 256, got %d", cfg.TransactionRecoveryBatchSize)
	}
	if cfg.ClientRequestTimeoutMS != 30000 {
		t.Errorf("Expected default ClientRequestTimeoutMS 30000, got %d", cfg.ClientRequestTimeoutMS)
	}
	if cfg.MaxTopics != 10000 || cfg.MaxPartitionsPerTopic != 1024 || cfg.MaxPartitions != 100000 {
		t.Errorf("unexpected default topic limits: topics=%d per_topic=%d total=%d", cfg.MaxTopics, cfg.MaxPartitionsPerTopic, cfg.MaxPartitions)
	}
	if cfg.MaxTransactions != 100000 || cfg.MaxTransactionRecords != 10000 || cfg.MaxTransactionBytes != 64*1024*1024 || cfg.MaxTransactionOffsets != 10000 {
		t.Errorf("unexpected default transaction limits: transactions=%d records=%d bytes=%d offsets=%d", cfg.MaxTransactions, cfg.MaxTransactionRecords, cfg.MaxTransactionBytes, cfg.MaxTransactionOffsets)
	}
	if cfg.DiskMinFreeBytes != 256*1024*1024 || cfg.DiskMinFreePercent != 5 {
		t.Errorf("unexpected default disk headroom: bytes=%d percent=%v", cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent)
	}
	if !cfg.FlushSyncOnAck {
		t.Error("expected FlushSyncOnAck to preserve synchronous acknowledgement by default")
	}
	if cfg.MaxInflightRequests != 256 || cfg.MaxInflightRequestBytes != 256*1024*1024 {
		t.Errorf("unexpected default request limits: requests=%d bytes=%d", cfg.MaxInflightRequests, cfg.MaxInflightRequestBytes)
	}
}

func TestLoadConfig_EnvOverrides(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte("log_segment_bytes: 123456\nlog_index_size_bytes: 2097152\ndisk_flush_batch_size: 7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONFIG_PATH", configPath)
	t.Setenv("BROKER_PORT", "9999")
	t.Setenv("BROKER_FAILURE_DOMAIN", "region-az.1")
	t.Setenv("LOG_RETENTION_HOURS", "24")
	t.Setenv("RAFT_SNAPSHOT_INTERVAL_MS", "250")
	t.Setenv("RAFT_SNAPSHOT_THRESHOLD", "16")
	t.Setenv("RAFT_TRAILING_LOGS", "0")
	t.Setenv("BOOTSTRAP_SOLE_VOTER", "true")
	t.Setenv("LEADER_REBALANCE_ENABLED", "false")
	t.Setenv("LEADER_REBALANCE_INTERVAL_MS", "1234")
	t.Setenv("LEADER_REBALANCE_MAX_MOVES_PER_CYCLE", "5")
	t.Setenv("TRANSACTION_COORDINATOR_SHARDS", "17")
	t.Setenv("TRANSACTION_RECOVERY_BATCH_SIZE", "19")
	t.Setenv("CLIENT_REQUEST_TIMEOUT_MS", "45000")
	t.Setenv("MAX_TOPICS", "123")
	t.Setenv("MAX_PARTITIONS_PER_TOPIC", "17")
	t.Setenv("MAX_PARTITIONS", "456")
	t.Setenv("MAX_TRANSACTIONS", "789")
	t.Setenv("MAX_TRANSACTION_RECORDS", "21")
	t.Setenv("MAX_TRANSACTION_BYTES", "8192")
	t.Setenv("MAX_TRANSACTION_OFFSETS", "22")
	t.Setenv("DISK_MIN_FREE_BYTES", "1048576")
	t.Setenv("DISK_MIN_FREE_PERCENT", "7.5")
	t.Setenv("FLUSH_SYNC_ON_ACK", "false")
	t.Setenv("ENABLE_DISTRIBUTION", "true")
	t.Setenv("INTERNAL_AUTH_TOKEN", "test-cluster-secret")
	t.Setenv("ALLOW_INSECURE_CLUSTER_TRANSPORT", "true")
	t.Setenv("MAX_INFLIGHT_REQUESTS", "17")
	t.Setenv("MAX_INFLIGHT_REQUEST_BYTES", "134217728")

	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.BrokerPort != 9999 {
		t.Errorf("Expected BrokerPort 9999 from env, got %d", cfg.BrokerPort)
	}
	if cfg.BrokerFailureDomain != "region-az.1" {
		t.Errorf("expected broker failure domain from environment, got %q", cfg.BrokerFailureDomain)
	}
	if cfg.RetentionHours != 24 {
		t.Errorf("Expected RetentionHours 24 from env, got %d", cfg.RetentionHours)
	}
	if cfg.RaftSnapshotIntervalMS != 250 {
		t.Errorf("Expected RaftSnapshotIntervalMS 250 from env, got %d", cfg.RaftSnapshotIntervalMS)
	}
	if cfg.RaftSnapshotThreshold != 16 {
		t.Errorf("Expected RaftSnapshotThreshold 16 from env, got %d", cfg.RaftSnapshotThreshold)
	}
	if cfg.RaftTrailingLogs != 0 {
		t.Errorf("Expected RaftTrailingLogs 0 from env, got %d", cfg.RaftTrailingLogs)
	}
	if !cfg.BootstrapSoleVoter {
		t.Error("Expected BootstrapSoleVoter true from env")
	}
	if cfg.LeaderRebalanceEnabled || cfg.LeaderRebalanceIntervalMS != 1234 || cfg.LeaderRebalanceMaxMovesPerCycle != 5 {
		t.Errorf("unexpected leader rebalance env values: enabled=%t interval=%d max_moves=%d", cfg.LeaderRebalanceEnabled, cfg.LeaderRebalanceIntervalMS, cfg.LeaderRebalanceMaxMovesPerCycle)
	}
	if cfg.TransactionCoordinatorShards != 17 {
		t.Errorf("Expected TransactionCoordinatorShards 17 from env, got %d", cfg.TransactionCoordinatorShards)
	}
	if cfg.TransactionRecoveryBatchSize != 19 {
		t.Errorf("Expected TransactionRecoveryBatchSize 19 from env, got %d", cfg.TransactionRecoveryBatchSize)
	}
	if cfg.ClientRequestTimeoutMS != 45000 {
		t.Errorf("Expected ClientRequestTimeoutMS 45000 from env, got %d", cfg.ClientRequestTimeoutMS)
	}
	if cfg.MaxTopics != 123 || cfg.MaxPartitionsPerTopic != 17 || cfg.MaxPartitions != 456 {
		t.Errorf("unexpected topic limits from env: topics=%d per_topic=%d total=%d", cfg.MaxTopics, cfg.MaxPartitionsPerTopic, cfg.MaxPartitions)
	}
	if cfg.MaxTransactions != 789 || cfg.MaxTransactionRecords != 21 || cfg.MaxTransactionBytes != 8192 || cfg.MaxTransactionOffsets != 22 {
		t.Errorf("unexpected transaction limits from env: transactions=%d records=%d bytes=%d offsets=%d", cfg.MaxTransactions, cfg.MaxTransactionRecords, cfg.MaxTransactionBytes, cfg.MaxTransactionOffsets)
	}
	if cfg.DiskMinFreeBytes != 1048576 || cfg.DiskMinFreePercent != 7.5 {
		t.Errorf("unexpected disk headroom from env: bytes=%d percent=%v", cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent)
	}
	if cfg.FlushSyncOnAck {
		t.Error("expected FlushSyncOnAck false from env")
	}
	if cfg.MaxInflightRequests != 17 || cfg.MaxInflightRequestBytes != 134217728 {
		t.Errorf("unexpected request limits from env: requests=%d bytes=%d", cfg.MaxInflightRequests, cfg.MaxInflightRequestBytes)
	}
	if cfg.SegmentSize != 123456 || cfg.IndexSize != 2097152 {
		t.Errorf("config file segment sizes were overwritten: segment=%d index=%d", cfg.SegmentSize, cfg.IndexSize)
	}
	if cfg.DiskFlushBatchSize != 7 {
		t.Errorf("Expected DiskFlushBatchSize 7 from config file, got %d", cfg.DiskFlushBatchSize)
	}
}

func TestLoadConfig_ExplicitFlagOverridesFile(t *testing.T) {
	if os.Getenv("CURSUS_CONFIG_FLAG_HELPER") == "1" {
		configPath := os.Getenv("CURSUS_CONFIG_FLAG_PATH")
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
		os.Args = []string{os.Args[0], "--config", configPath, "--port", "9123", "--log-level", "error", "--leader-rebalance-enabled=true", "--leader-rebalance-interval-ms", "222", "--leader-rebalance-max-moves-per-cycle", "3"}
		cfg, err := config.LoadConfig()
		if err != nil {
			t.Fatal(err)
		}
		if cfg.BrokerPort != 9123 || cfg.LogLevel != util.LogLevelError || cfg.DiskFlushBatchSize != 7 || !cfg.LeaderRebalanceEnabled || cfg.LeaderRebalanceIntervalMS != 222 || cfg.LeaderRebalanceMaxMovesPerCycle != 3 {
			t.Fatalf("unexpected precedence result: port=%d log=%v batch=%d leader_rebalance=%t interval=%d max_moves=%d", cfg.BrokerPort, cfg.LogLevel, cfg.DiskFlushBatchSize, cfg.LeaderRebalanceEnabled, cfg.LeaderRebalanceIntervalMS, cfg.LeaderRebalanceMaxMovesPerCycle)
		}
		return
	}

	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(configPath, []byte("broker_port: 9001\nlog_level: 1\ndisk_flush_batch_size: 7\nleader_rebalance_enabled: false\nleader_rebalance_interval_ms: 111\nleader_rebalance_max_moves_per_cycle: 2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestLoadConfig_ExplicitFlagOverridesFile$")
	cmd.Env = append(os.Environ(), "CURSUS_CONFIG_FLAG_HELPER=1", "CURSUS_CONFIG_FLAG_PATH="+configPath)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("config flag helper failed: %v\n%s", err, output)
	}
}

func TestConfigNormalizeCleanupPolicies(t *testing.T) {
	for input, expected := range map[string]string{
		"compact":        config.CleanupPolicyCompact,
		"delete":         config.CleanupPolicyDelete,
		"compact,delete": config.CleanupPolicyDeleteCompact,
		"delete,compact": config.CleanupPolicyDeleteCompact,
	} {
		cfg := config.DefaultConfig()
		cfg.CleanupPolicy = input
		cfg.Normalize()
		if cfg.CleanupPolicy != expected {
			t.Fatalf("cleanup policy %q normalized to %q, want %q", input, cfg.CleanupPolicy, expected)
		}
	}

	cfg := config.DefaultConfig()
	cfg.CleanupPolicy = "unknown"
	cfg.Normalize()
	if cfg.CleanupPolicy != config.CleanupPolicyDelete {
		t.Fatalf("invalid cleanup policy normalized to %q", cfg.CleanupPolicy)
	}
}

func TestConfig_Normalize(t *testing.T) {
	cfg := &config.Config{}
	cfg.BrokerPort = -1
	cfg.Normalize()
	if cfg.BrokerPort != 9000 {
		t.Errorf("Normalize should have reset BrokerPort to 9000, got %d", cfg.BrokerPort)
	}
	if cfg.TransactionCoordinatorShards != 50 {
		t.Errorf("Normalize should have reset TransactionCoordinatorShards to 50, got %d", cfg.TransactionCoordinatorShards)
	}
	if cfg.TransactionRecoveryBatchSize != 256 {
		t.Errorf("Normalize should have reset TransactionRecoveryBatchSize to 256, got %d", cfg.TransactionRecoveryBatchSize)
	}
	if cfg.MaxTopics != 10000 || cfg.MaxPartitionsPerTopic != 1024 || cfg.MaxPartitions != 100000 {
		t.Errorf("Normalize should restore topic limits, got topics=%d per_topic=%d total=%d", cfg.MaxTopics, cfg.MaxPartitionsPerTopic, cfg.MaxPartitions)
	}
	if cfg.MaxTransactions != 100000 || cfg.MaxTransactionRecords != 10000 || cfg.MaxTransactionBytes != 64*1024*1024 || cfg.MaxTransactionOffsets != 10000 {
		t.Errorf("Normalize should restore transaction limits, got transactions=%d records=%d bytes=%d offsets=%d", cfg.MaxTransactions, cfg.MaxTransactionRecords, cfg.MaxTransactionBytes, cfg.MaxTransactionOffsets)
	}
	if cfg.DiskMinFreeBytes != 256*1024*1024 || cfg.DiskMinFreePercent != 5 {
		t.Errorf("Normalize should restore disk headroom, got bytes=%d percent=%v", cfg.DiskMinFreeBytes, cfg.DiskMinFreePercent)
	}
	if cfg.MaxInflightRequests != 256 || cfg.MaxInflightRequestBytes != 256*1024*1024 {
		t.Errorf("Normalize should restore request limits, got requests=%d bytes=%d", cfg.MaxInflightRequests, cfg.MaxInflightRequestBytes)
	}
	if cfg.LeaderRebalanceIntervalMS != 30000 || cfg.LeaderRebalanceMaxMovesPerCycle != 8 {
		t.Errorf("Normalize should restore leader rebalance limits, got interval=%d max_moves=%d", cfg.LeaderRebalanceIntervalMS, cfg.LeaderRebalanceMaxMovesPerCycle)
	}
}

func TestConfigNormalizeLeaderRebalanceLimits(t *testing.T) {
	for _, values := range [][2]int{{0, 0}, {-1, -1}} {
		cfg := config.DefaultConfig()
		cfg.LeaderRebalanceIntervalMS = values[0]
		cfg.LeaderRebalanceMaxMovesPerCycle = values[1]
		cfg.Normalize()
		if cfg.LeaderRebalanceIntervalMS != 30000 || cfg.LeaderRebalanceMaxMovesPerCycle != 8 {
			t.Fatalf("normalized interval=%d max_moves=%d", cfg.LeaderRebalanceIntervalMS, cfg.LeaderRebalanceMaxMovesPerCycle)
		}
	}
}

func TestConfigNormalizeReservesOneMaximumFramePerListener(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.EnabledDistribution = true
	cfg.InternalBrokerPort = 9002
	cfg.MaxInflightRequestBytes = 128 * 1024 * 1024
	cfg.Normalize()
	if cfg.MaxInflightRequestBytes != 256*1024*1024 {
		t.Fatalf("distributed request budget = %d, want 256 MiB", cfg.MaxInflightRequestBytes)
	}
}
