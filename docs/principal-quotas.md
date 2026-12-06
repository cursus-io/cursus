# Broker-local client quotas

[KIP-124](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/68715211/KIP-124+-+Request+rate+quotas)
adds a quota on broker processing time. Kafka 4.1's
[ClientRequestQuotaManager](https://github.com/apache/kafka/blob/4.1.0/core/src/main/java/kafka/server/ClientRequestQuotaManager.java)
associates request and network thread time with the authenticated session and
client ID. It records internal work separately.

Cursus uses authenticated principals as quota keys. Client IDs can change
freely without resetting those quotas. Cursus initially limits admitted
request count, decoded request bytes and handlers in flight. Equal request
counts can still have different CPU and response costs. Rejected requests
consume no rate tokens and enter no quota queue. Known principals have
independent buckets and anonymous traffic shares one bucket per broker.

Enable limits with `principal_quota.requests_per_second`,
`principal_quota.request_bytes_per_second`, and
`principal_quota.max_inflight`. The corresponding environment variables are
`PRINCIPAL_QUOTA_REQUESTS_PER_SECOND`,
`PRINCIPAL_QUOTA_REQUEST_BYTES_PER_SECOND`, and
`PRINCIPAL_QUOTA_MAX_INFLIGHT`. Zero disables the corresponding limit.
Each rate bucket holds one second of traffic. A single decoded request larger
than the configured byte capacity is rejected with `retryable=false`.

The broker rejects quota-limited requests before dispatch with
`principal_quota_exceeded`. Requests that suppress replies retain that contract.
The request-admission rejection counter records quota rejections without
identifying users. Limits apply per receiving broker.

Regression checks should demonstrate that an overloaded principal cannot
consume another principal's buckets, reconnecting cannot clear usage, and a
rejection occurs before state mutation. The broker-wide memory and request
budgets still protect queued frames. Recovery traffic needs its existing
internal reservation, even while a client principal is saturated.
The quota check adds no replica read, hash, write or transfer work. A
production load check should record admitted/rejected throughput, latency
percentiles for quiet and noisy clients, recovery throughput, and the recovery
read, write, hash and transfer counters.
