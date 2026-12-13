package topic

import (
	"fmt"
	"strings"

	"github.com/cursus-io/cursus/pkg/config"
)

const (
	PartitionerHashKey      = "hash_key"
	PartitionerFixedHashKey = "fixed_hash_key"
	PartitionerRoundRobin   = "round_robin"
	AuthPolicyOpen          = "open"
	AuthPolicyDenyWrite     = "deny_write"
	AuthPolicyDenyRead      = "deny_read"
	AuthPolicyACL           = "acl"
)

type Policy struct {
	RetentionHours    int      `json:"retention_hours,omitempty"`
	RetentionBytes    int64    `json:"retention_bytes,omitempty"`
	CleanupPolicy     string   `json:"cleanup_policy"`
	Partitioner       string   `json:"partitioner"`
	AuthPolicy        string   `json:"auth_policy"`
	ReadACL           []string `json:"read_acl,omitempty"`
	WriteACL          []string `json:"write_acl,omitempty"`
	MinInSyncReplicas *int     `json:"min_in_sync_replicas,omitempty"`
	AggregateReplay   bool     `json:"aggregate_replay,omitempty"`
	SnapshotRetention string   `json:"snapshot_retention,omitempty"`
}

func (p Policy) EffectiveSnapshotRetention() string {
	if p.SnapshotRetention == "" {
		return "off"
	}
	return p.SnapshotRetention
}

func DefaultPolicy() Policy {
	return Policy{
		CleanupPolicy: config.CleanupPolicyDelete,
		Partitioner:   PartitionerHashKey,
		AuthPolicy:    AuthPolicyOpen,
	}
}

// ConsumerMetadataPolicy is broker-owned and cannot inherit application retention.
// Retention fields remain zero in the manifest for wire compatibility; DiskHandler
// interprets the internal topic as infinite-retention compact storage.
func ConsumerMetadataPolicy() Policy {
	return Policy{
		CleanupPolicy: config.CleanupPolicyCompact,
		Partitioner:   PartitionerHashKey,
		AuthPolicy:    AuthPolicyOpen,
	}
}

func (p Policy) Normalize() (Policy, error) {
	p = p.Clone()
	if p.CleanupPolicy == "" {
		p.CleanupPolicy = config.CleanupPolicyDelete
	}
	normalizedCleanup, ok := config.NormalizeCleanupPolicy(p.CleanupPolicy)
	if !ok {
		return p, fmt.Errorf("invalid cleanup policy %q", p.CleanupPolicy)
	}
	p.CleanupPolicy = normalizedCleanup

	if p.Partitioner == "" {
		p.Partitioner = PartitionerHashKey
	}
	p.Partitioner = strings.ToLower(strings.TrimSpace(p.Partitioner))
	switch p.Partitioner {
	case PartitionerHashKey, PartitionerFixedHashKey, PartitionerRoundRobin:
	default:
		return p, fmt.Errorf("invalid partitioner %q", p.Partitioner)
	}

	if p.AuthPolicy == "" {
		p.AuthPolicy = AuthPolicyOpen
	}
	p.AuthPolicy = strings.ToLower(strings.TrimSpace(p.AuthPolicy))
	switch p.AuthPolicy {
	case AuthPolicyOpen, AuthPolicyDenyWrite, AuthPolicyDenyRead, AuthPolicyACL:
	default:
		return p, fmt.Errorf("invalid auth policy %q", p.AuthPolicy)
	}

	if p.RetentionHours < 0 {
		return p, fmt.Errorf("retention_hours must be >= 0")
	}
	if p.RetentionBytes < 0 {
		return p, fmt.Errorf("retention_bytes must be >= 0")
	}
	if p.MinInSyncReplicas != nil && *p.MinInSyncReplicas < 1 {
		return p, fmt.Errorf("min_in_sync_replicas must be >= 1")
	}
	switch p.SnapshotRetention {
	case "", "off", "state":
	default:
		return p, fmt.Errorf("invalid snapshot_retention %q", p.SnapshotRetention)
	}
	return p, nil
}

// Clone returns a detached policy so optional values and ACL slices cannot
// alias durable topic state.
func (p Policy) Clone() Policy {
	p.ReadACL = append([]string(nil), p.ReadACL...)
	p.WriteACL = append([]string(nil), p.WriteACL...)
	if p.MinInSyncReplicas != nil {
		value := *p.MinInSyncReplicas
		p.MinInSyncReplicas = &value
	}
	return p
}

// EffectiveMinInSyncReplicas resolves the topic override against the broker
// default. Invalid broker defaults are treated as one at the usage boundary.
func (p Policy) EffectiveMinInSyncReplicas(brokerDefault int) int {
	if p.MinInSyncReplicas != nil {
		return *p.MinInSyncReplicas
	}
	if brokerDefault < 1 {
		return 1
	}
	return brokerDefault
}

func validateCleanupPolicyForTopic(policy Policy, cfg *config.Config, eventSourcing bool) error {
	if policy.AggregateReplay && !eventSourcing {
		return fmt.Errorf("aggregate_replay requires event_sourcing")
	}
	if policy.SnapshotRetention != "" && policy.SnapshotRetention != "off" {
		if !eventSourcing || policy.CleanupPolicy != config.CleanupPolicyDelete {
			return fmt.Errorf("snapshot_retention requires event_sourcing and cleanup_policy=delete")
		}
		if policy.AggregateReplay {
			return fmt.Errorf("snapshot_retention=state cannot preserve aggregate_replay history")
		}
	}
	if !config.HasCleanupPolicy(policy.CleanupPolicy, config.CleanupPolicyCompact) {
		return nil
	}
	if eventSourcing {
		return fmt.Errorf("cleanup policy compact is not supported for event-sourcing topics")
	}
	return nil
}

func (p Policy) CanRead() bool {
	return p.AuthPolicy != AuthPolicyDenyRead
}

func (p Policy) CanWrite() bool {
	return p.AuthPolicy != AuthPolicyDenyWrite
}

func (p Policy) CanReadPrincipal(principal string) bool {
	if p.AuthPolicy == AuthPolicyDenyRead {
		return false
	}
	if p.AuthPolicy != AuthPolicyACL {
		return true
	}
	return aclContains(p.ReadACL, principal)
}

func (p Policy) CanWritePrincipal(principal string) bool {
	if p.AuthPolicy == AuthPolicyDenyWrite {
		return false
	}
	if p.AuthPolicy != AuthPolicyACL {
		return true
	}
	return aclContains(p.WriteACL, principal)
}

func aclContains(acl []string, principal string) bool {
	principal = strings.TrimSpace(principal)
	if principal == "" {
		return false
	}
	for _, item := range acl {
		item = strings.TrimSpace(item)
		if item == "*" || item == principal {
			return true
		}
	}
	return false
}
