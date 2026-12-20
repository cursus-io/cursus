package e2e

import (
	"strings"
	"testing"

	"github.com/cursus-io/cursus/pkg/wire"
)

func TestRetryClassificationIncludesOnlyIdempotentPublish(t *testing.T) {
	if !isIdempotent("PUBLISH topic=orders producerId=p1 seqNum=1 epoch=1 isIdempotent=true message=value") {
		t.Fatal("idempotent publish must be safe to retry after an ambiguous response")
	}
	if isIdempotent("PUBLISH topic=orders producerId=p1 seqNum=1 epoch=1 message=value") {
		t.Fatal("non-idempotent publish must not be retried after an ambiguous response")
	}
	if !isIdempotent("FETCH_OFFSET topic=orders partition=0 group=workers") {
		t.Fatal("read-only offset fetch must remain retryable")
	}
	for _, command := range []string{
		"CREATE topic=orders partitions=1 idempotent=true",
		"CREATE topic=orders partitions=1 idempotent=false",
	} {
		if !isIdempotent(command) {
			t.Fatalf("identical topic definition replay must be safe: %s", command)
		}
	}
}

func TestRetryableBrokerErrorsRequireIdempotentCommands(t *testing.T) {
	retryable := &wire.BrokerError{Code: "replication_unavailable", Retryable: true}
	permanent := &wire.BrokerError{Code: "producer_fenced", Retryable: false}
	idempotent := "PUBLISH topic=orders producerId=p1 seqNum=1 epoch=1 isIdempotent=true message=value"
	nonIdempotent := "PUBLISH topic=orders producerId=p1 seqNum=1 epoch=1 message=value"

	if !shouldRetryBrokerError(idempotent, retryable) {
		t.Fatal("retryable broker error must be retried for an idempotent command")
	}
	if shouldRetryBrokerError(nonIdempotent, retryable) {
		t.Fatal("ambiguous non-idempotent command must not be retried")
	}
	if shouldRetryBrokerError(idempotent, permanent) {
		t.Fatal("non-retryable broker error must not be retried")
	}
}

func TestRetryableJoinGroupRequiresARejectionBeforeMemberPersistence(t *testing.T) {
	join := "JOIN_GROUP topic=orders group=workers member=member-1"
	for _, brokerErr := range []*wire.BrokerError{
		{Code: "coordinator_not_available", Retryable: true},
		{Code: "consumer_metadata_recovering", Retryable: true},
		{Code: "topic_materialization_pending", Retryable: true, Fields: map[string]string{"reason": "local handler unavailable"}},
	} {
		if !shouldRetryBrokerError(join, brokerErr) {
			t.Fatalf("pre-persistence rejection must be retryable: %+v", brokerErr)
		}
	}

	possiblyApplied := &wire.BrokerError{
		Code: "coordinator_not_available", Retryable: true,
		Fields: map[string]string{"reason": "persist group lifecycle: response lost"},
	}
	if shouldRetryBrokerError(join, possiblyApplied) {
		t.Fatal("JOIN_GROUP must not retry when durable member creation may have run")
	}
}

func TestSuccessfulResponseAcceptsWireTextAndStructuredPublishResults(t *testing.T) {
	for _, response := range []string{
		"OK",
		"OK topic=orders",
		`{"status":"OK","last_offset":4}`,
	} {
		if !isSuccessfulResponse(response) {
			t.Fatalf("valid response rejected: %s", response)
		}
	}
	for _, response := range []string{"", "ERROR: failed", `{"status":"ERROR"}`, `{"last_offset":4}`} {
		if isSuccessfulResponse(response) {
			t.Fatalf("invalid response accepted: %s", response)
		}
	}
}

func TestCoordinatorHandoffRetryPreservesConsumerIdentity(t *testing.T) {
	for _, command := range []string{
		"COMMIT_OFFSET topic=orders group=workers partition=0 offset=7 generation=1 member=m",
		"SYNC_GROUP topic=orders group=workers generation=1 member=m",
		"HEARTBEAT topic=orders group=workers generation=1 member=m",
	} {
		for _, code := range []string{"consumer_metadata_recovering", "coordinator_not_available"} {
			if !shouldRetryBrokerError(command, &wire.BrokerError{Code: code, Retryable: true}) {
				t.Fatalf("coordinator handoff must retry %s: %s", command, code)
			}
		}
		if shouldRetryBrokerError(command, &wire.BrokerError{Code: "GEN_MISMATCH", Retryable: false}) {
			t.Fatalf("stale membership must remain fenced: %s", command)
		}
		if strings.HasPrefix(command, "COMMIT_OFFSET") || strings.HasPrefix(command, "HEARTBEAT") {
			if !isIdempotent(command) {
				t.Fatalf("the identical membership-fenced request must survive an ambiguous response: %s", command)
			}
		} else if isIdempotent(command) {
			t.Fatalf("ambiguous membership operation failures remain distinct: %s", command)
		}
	}
}

func TestOffsetRetryRequiresCompleteMembershipFence(t *testing.T) {
	for _, command := range []string{
		"COMMIT_OFFSET topic=orders group=workers partition=0 offset=7 member=m",
		"COMMIT_OFFSET topic=orders group=workers partition=0 offset=7 generation=1",
		"COMMIT_OFFSET topic=orders group=workers partition=0 generation=1 member=m",
		"COMMIT_OFFSET topic=orders group=workers partition=0 offset=7 generation=0 member=m",
		"JOIN_GROUP topic=orders group=workers member=m",
		"HEARTBEAT topic=orders group=workers member=m",
		"HEARTBEAT topic=orders group=workers generation=1",
		"HEARTBEAT topic=orders group=workers generation=0 member=m",
		"HEARTBEAT topic=orders group=workers generation=1 member=m protocol=cooperative",
	} {
		if isIdempotent(command) {
			t.Fatalf("incomplete or non-idempotent consumer identity must not be replayed: %s", command)
		}
	}
}

func TestTransactionalOffsetStagingRetriesOnlyPreAdmissionRejection(t *testing.T) {
	command := "SEND_OFFSETS_TO_TXN transactional_id=tx producerId=p epoch=1 topic=orders group=workers member=m generation=1 offsets=P0:7"
	for _, code := range []string{"consumer_metadata_recovering", "coordinator_not_available"} {
		if !shouldRetryBrokerError(command, &wire.BrokerError{Code: code, Retryable: true}) {
			t.Fatalf("pre-staging rejection must retry: %s", code)
		}
		if shouldRetryBrokerError(command, &wire.BrokerError{Code: code, Retryable: true, Fields: map[string]string{"reason": "mutation outcome unknown"}}) {
			t.Fatalf("post-staging ambiguity must not retry: %s", code)
		}
	}
	if isIdempotent(command) {
		t.Fatal("an ambiguous offset staging transport failure must not be retried")
	}
}
