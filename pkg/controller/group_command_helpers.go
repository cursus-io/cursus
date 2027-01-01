package controller

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/cursus-io/cursus/pkg/coordinator"
	"github.com/cursus-io/cursus/pkg/protocol"
	"github.com/cursus-io/cursus/pkg/topic"
	"github.com/cursus-io/cursus/util"
)

var (
	topicPatternMu           sync.RWMutex
	topicPatternCache        = make(map[string]*regexp.Regexp)
	maxTopicPatternCacheSize = 1024
)

func (ch *CommandHandler) resolveGroupOffsetTopic(groupName, topicName string) (string, string) {
	if ch.Coordinator == nil {
		return topicName, ""
	}
	group := ch.Coordinator.GetGroup(groupName)
	if group == nil {
		return topicName, ""
	}
	if len(group.Topics) > 0 {
		for _, subscribedTopic := range group.Topics {
			if subscribedTopic == topicName {
				return topicName, ""
			}
		}
		expected := strings.Join(group.Topics, ",")
		if group.TopicPattern != "" {
			expected = group.TopicPattern
		}
		return "", fmt.Sprintf("ERROR: topic_not_assigned_to_group expected=%s actual=%s", expected, topicName)
	}
	offsetTopic, ok := resolveOffsetTopic(group.TopicName, topicName)
	if !ok {
		return "", fmt.Sprintf("ERROR: topic_not_assigned_to_group expected=%s actual=%s", group.TopicName, topicName)
	}
	return offsetTopic, ""
}

func resolveOffsetTopic(groupTopic, requestedTopic string) (string, bool) {
	if groupTopic == requestedTopic {
		return requestedTopic, true
	}
	if isTopicMatched(groupTopic, requestedTopic) {
		return requestedTopic, true
	}
	if isTopicMatched(requestedTopic, groupTopic) {
		return groupTopic, true
	}
	return "", false
}

func formatReplicatedGroupError(err error, fallbackCode string) string {
	msg := err.Error()
	if idx := strings.Index(msg, "ERROR:"); idx >= 0 {
		return msg[idx:]
	}
	return fmt.Sprintf("ERROR: %s reason=%q", fallbackCode, msg)
}

func formatCoordinatorError(err error) string {
	if err == nil {
		return "OK"
	}
	msg := err.Error()
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if protocol.IsErrorResponse(cause.Error()) {
			return cause.Error()
		}
	}
	if strings.Contains(msg, "offset regression") {
		return fmt.Sprintf("ERROR: offset_regression reason=%q", msg)
	}
	if strings.Contains(msg, "not found") {
		return fmt.Sprintf("ERROR: group_not_found reason=%q", msg)
	}
	return fmt.Sprintf("ERROR: coordinator_error reason=%q", msg)
}

// Only the direct admission sentinel proves that JOIN did not persist a member.
// A wrapped persistence error can describe an ambiguous append and must retain
// its reason; clients must not interpret it as a safe pre-persistence retry.
func formatJoinAdmissionError(err error, fallbackCode string) string {
	if err == coordinator.ErrConsumerMetadataRecovering {
		return err.Error()
	}
	return fmt.Sprintf("ERROR: %s reason=%q", fallbackCode, err.Error())
}

// Routing performs another readiness check after command preflight. A history
// publication can close admission between those checks, before any mutation.
// Preserve only that direct sentinel; a wrapped persistence error is ambiguous.
func formatCoordinatorRouteError(err error) string {
	if err == coordinator.ErrConsumerMetadataRecovering {
		return err.Error()
	}
	return coordinatorUnavailableResponse
}

// Keep storage diagnostics private and never apply a reset policy to an
// unavailable range. A real empty partition still returns a valid zero range.
func consumerOffsetRange(p *topic.Partition, topicName string) (topic.PartitionOffsetRange, error) {
	r, err := p.ReadOffsetRange()
	if err != nil {
		return topic.PartitionOffsetRange{}, fmt.Errorf("ERROR: partition_recovery_pending topic=%s partition=%d", topicName, p.ID())
	}
	return r, nil
}

// resolveOffset determines the starting offset for a consumer.
func (ch *CommandHandler) resolveOffset(p *topic.Partition, topicName string, cArgs CommonArgs) (uint64, error) {
	savedOffset, found, err := ch.stableGroupOffset(cArgs.GroupName, topicName, cArgs.PartitionID)
	if err != nil {
		return 0, err
	}
	if found {
		// Preserve a cooperative worker's explicit resume position without
		// advancing its durable offset or bypassing transaction stability.
		if cArgs.Ownership != nil && cArgs.HasOffset && cArgs.Offset > savedOffset {
			return cArgs.Offset, nil
		}
		r, err := consumerOffsetRange(p, topicName)
		if err != nil {
			return 0, err
		}
		if resetOffset, reset := resetRetainedOffset(savedOffset, r, cArgs.AutoOffsetReset); reset {
			util.Warn("Committed offset %d for group %s topic %s partition %d is outside the readable range; resetting to %d (%s)",
				savedOffset, cArgs.GroupName, topicName, cArgs.PartitionID, resetOffset, cArgs.AutoOffsetReset)
			return resetOffset, nil
		}
		return savedOffset, nil
	}
	return resetConsumerOffset(p, topicName, cArgs)
}

func resetConsumerOffset(p *topic.Partition, topicName string, cArgs CommonArgs) (uint64, error) {
	if cArgs.HasOffset {
		util.Debug("Using explicitly requested offset %d", cArgs.Offset)
		return cArgs.Offset, nil
	}

	if cArgs.AutoOffsetReset == "latest" {
		r, err := consumerOffsetRange(p, topicName)
		if err != nil {
			return 0, err
		}
		util.Debug("Reset policy 'latest': starting at %d", r.Latest)
		return r.Latest, nil
	}

	util.Debug("Reset policy 'earliest': starting at 0")
	return 0, nil
}

// stableGroupOffset consults the owner of the group's metadata, which need not
// be the input partition leader. A follower's local offset view is insufficient
// to decide whether an input has a pending transaction reservation.
func (ch *CommandHandler) stableGroupOffset(groupName, topicName string, partition int) (uint64, bool, error) {
	if ch.Config != nil && ch.Config.EnabledDistribution {
		if ch.Cluster == nil || ch.Cluster.Router == nil {
			return 0, false, fmt.Errorf("ERROR: coordinator_not_available")
		}
		owner, _, err := ch.Cluster.Router.FindCoordinator(groupName)
		if err != nil {
			return 0, false, fmt.Errorf("%s", coordinatorUnavailableResponse)
		}
		if owner != ch.Cluster.Router.BrokerID() {
			cmd := fmt.Sprintf("FETCH_OFFSET topic=%s partition=%d group=%s include_found=true", topicName, partition, groupName)
			response, err := ch.Cluster.Router.ForwardToCoordinator(groupName, cmd)
			if err != nil {
				return 0, false, fmt.Errorf("ERROR: coordinator_not_available reason=%q", err.Error())
			}
			return parseStableOffsetResponse(response)
		}
		if _, local, err := ch.checkCoordinator(groupName); err != nil || !local {
			return 0, false, fmt.Errorf("%s", coordinatorUnavailableResponse)
		}
	}
	if ch.Coordinator == nil {
		if ch.Config != nil && ch.Config.EnabledDistribution {
			return 0, false, fmt.Errorf("ERROR: coordinator_not_available")
		}
		return 0, false, nil
	}
	return ch.Coordinator.GetStableOffset(groupName, topicName, partition)
}

func parseStableOffsetResponse(response string) (uint64, bool, error) {
	if parsed, ok := protocol.ParseErrorResponse(response); ok {
		if parsed.Code == "group_not_found" {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("%s", response)
	}
	if !strings.HasPrefix(response, "OK ") {
		return 0, false, fmt.Errorf("ERROR: coordinator_not_available reason=%q", "invalid stable offset response")
	}
	fields := parseKeyValueArgs(strings.TrimPrefix(response, "OK "))
	offset, offsetErr := strconv.ParseUint(fields["offset"], 10, 64)
	found, foundErr := strconv.ParseBool(fields["found"])
	if offsetErr != nil || foundErr != nil || (!found && offset != 0) {
		return 0, false, fmt.Errorf("ERROR: coordinator_not_available reason=%q", "coordinator lacks a valid stable offset response")
	}
	return offset, found, nil
}

func resetRetainedOffset(savedOffset uint64, offsetRange topic.PartitionOffsetRange, policy string) (uint64, bool) {
	if savedOffset >= offsetRange.Earliest && savedOffset <= offsetRange.Latest {
		return savedOffset, false
	}
	switch policy {
	case "earliest":
		return offsetRange.Earliest, true
	case "latest":
		return offsetRange.Latest, true
	default:
		return savedOffset, false
	}
}

func (ch *CommandHandler) ValidateOwnership(groupName, memberID string, generation int, partition int) bool {
	return ch.ValidateOwnershipFailure(groupName, memberID, generation, partition) == ""
}

func (ch *CommandHandler) ValidateOwnershipFailure(groupName, memberID string, generation int, partition int) string {
	if ch.Coordinator == nil {
		util.Debug("failed to validate ownership: Coordinator is nil.")
		return "ERROR: coordinator_not_available"
	}
	return ch.Coordinator.ValidateOwnershipFailure(groupName, memberID, generation, partition)
}

func isTopicMatched(pattern, topicName string) bool {
	if pattern == topicName {
		return true
	}
	if strings.ContainsAny(pattern, "*?") {
		return matchTopicPattern(pattern, topicName)
	}
	return false
}

func matchTopicPattern(pattern, topicName string) bool {
	topicPatternMu.RLock()
	cached, ok := topicPatternCache[pattern]
	topicPatternMu.RUnlock()
	if ok {
		return cached.MatchString(topicName)
	}

	escaped := regexp.QuoteMeta(pattern)
	regexPattern := strings.ReplaceAll(escaped, `\*`, ".*")
	regexPattern = strings.ReplaceAll(regexPattern, `\?`, ".")
	compiled, err := regexp.Compile("^" + regexPattern + "$")
	if err != nil {
		util.Error("Regex compile error for pattern %s: %v", pattern, err)
		return false
	}

	topicPatternMu.Lock()
	if len(topicPatternCache) >= maxTopicPatternCacheSize {
		topicPatternCache = make(map[string]*regexp.Regexp)
	}
	topicPatternCache[pattern] = compiled
	topicPatternMu.Unlock()
	return compiled.MatchString(topicName)
}
