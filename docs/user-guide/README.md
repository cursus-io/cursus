# Getting Started

This guide starts one local broker and exercises it with the in-repository Go SDK examples. See [Installation](installation.md) for build/container details and [Configuration](configuration.md) before production use.

## Start With Docker

```bash
docker pull ghcr.io/cursus-io/cursus:latest
docker run --rm --name cursus \
  -p 127.0.0.1:9000:9000 -p 127.0.0.1:9080:9080 -p 127.0.0.1:9100:9100 \
  -e BROKER_BIND_ADDRESS=0.0.0.0 \
  -e ALLOW_INSECURE_CLIENT_TRANSPORT=true \
  -v cursus-data:/data/logs \
  ghcr.io/cursus-io/cursus:latest
```

This development-only plaintext command requires Docker Engine 28.3.3 or newer so loopback-published ports remain host-local. On older engines, configure TLS and SASL before publishing the broker port.

The default ports are:

| Port | Purpose |
|---:|---|
| 9000 | Wire v2 TCP client protocol |
| 9080 | `/live`, `/ready` |
| 9100 | Prometheus `/metrics` |

In another terminal:

```bash
curl -f http://localhost:9080/live
curl -f http://localhost:9080/ready
curl -f http://localhost:9100/metrics
```

For production, mount a configuration, enable client TLS/auth, configure a separate broker-internal mTLS listener for clusters, and use durable storage.

## Start From Source

Cursus requires Go 1.25.0 or newer.

```bash
git clone https://github.com/cursus-io/cursus.git
cd cursus
make build
./bin/cursus
```

Development mode:

```bash
make run
```

`make build` creates `bin/cursus`, `bin/cursusctl`, `bin/cursus-cli`, and
`bin/cursus-storage`.
Benchmarks run through Docker/Go test workloads; there is no benchmark binary.

## Publish And Consume With Go Examples

With the broker running:

```bash
cd examples
go run ./publisher
```

Then run the consumer:

```bash
cd examples
go run ./consumer
```

`examples/config.yaml` uses `localhost:9000`, topic `example-topic`, and group `example-group`. The default Go consumer uses broker-owned offset resume and `read_committed`; after successful processing it commits the next offset. Edit the example configuration or construct `sdk.ConsumerConfig` directly for `auto_offset_reset`, TLS/auth, and other settings.

## CLI Scope

```bash
./bin/cursusctl --broker localhost:9000 LIST
```

Use `cursusctl` for one command against a running broker. See the
[operator CLI flags](../reference/command-interface.md#operator-cli) for TLS
and authentication. Use `./bin/cursus-cli` for local command exploration
against separate development storage. That shell opens its own broker
components and executes commands in-process.

Raw `nc localhost 9000` text is not valid because every connection must complete the Wire v2 binary handshake and exchange `CRS2` frames.

## Standalone And Cluster Modes

Standalone mode is the default. Cluster mode adds Raft metadata, partition leaders, group/transaction coordinator routing, replication quorum, and broker-internal authentication/mTLS. Client commands remain the same and redirects identify the correct owner.

Use the checked-in E2E compose topology as a development reference:

```bash
make e2e
```

The 100000-record standalone/cluster benchmark is intentionally opt-in:

```bash
RUN_E2E_BENCHMARK=1 go test -v -timeout 30m ./test/e2e-benchmark/...
```

## Essential Semantics

- offsets are `nextOffset`; commit `lastProcessedOffset + 1`,
- process before commit for at-least-once delivery,
- `read_committed` is the default; `read_uncommitted` exposes raw control records,
- one broker transaction may commit offsets for one `(topic, group, member, generation)` scope,
- initialize a new producer epoch before each new transaction; finalization retry keeps the old epoch,
- ordering is per partition,
- retention deletion can move the earliest offset,
- keyed compaction creates physical holes without renumbering logical offsets,
- distributed application-topic compaction runs only behind protocol/full-ISR/HWM/lifecycle safety gates; event-sourcing topics reject compaction.

## Next Steps

- [Wire Protocol](../protocol-spec.md)
- [SDK Overview](../sdk-overview.md)
- [Consumer Groups](../core/topic/consumer-groups.md)
- [Event Sourcing](event-sourcing.md)
- [Observability](../reference/observability.md)
- [Performance](../reference/performance.md)
