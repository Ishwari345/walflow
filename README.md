# walflow

**A PostgreSQL Change Data Capture engine.** It reads the database's write-ahead log through logical
replication and turns every committed change into an ordered, deduplicable event stream, delivered
**at-least-once** to webhooks, Redis Streams or files. Think "a small, readable Debezium" in async Python.

```
Postgres WAL ─► replication slot ─► pgoutput decoder ─► transformers ─► per-key partitions ─► sinks
                       ▲                                                         │
                       └──────────── ack LSN only after every sink confirmed ◄───┘
```

## Why this exists

Applications that write to a database *and* then update a cache, search index or another service have
the **dual-write problem**: if the second write fails, the two systems silently diverge. CDC removes it:
write only to Postgres and let the database's own commit log drive everything downstream. Committed
changes are guaranteed to appear, in order, exactly because they come from the log.

## Features

| | |
|---|---|
| **Correctness** | At-least-once delivery. The slot position is acknowledged only after every sink confirmed (or the event is safely in the DLQ). Verified with a `kill -9` chaos test. |
| **Ordering** | Strictly ordered *per row key* (hash-partitioned workers), parallel across keys. |
| **Idempotency** | Deterministic event ids (`<commit LSN>:<index>`); Redis sink de-duplicates atomically; webhook carries an idempotency header. |
| **Snapshot → stream handoff** | Consistent initial copy via an exported slot snapshot: no gaps, no overlap. Proven by a test that writes concurrently. |
| **Own `pgoutput` decoder** | Parses the binary logical-replication protocol directly (insert / update / delete / truncate, TOAST, schema changes). |
| **Resilience** | Exponential backoff + jitter, per-sink circuit breaker, poison-message isolation, dead-letter queue with replay, automatic reconnect. |
| **Backpressure** | Bounded queues: a slow sink slows the reader instead of exhausting memory. |
| **Schema evolution** | `ALTER TABLE` mid-stream is handled; every event carries a persisted `schema_version`. |
| **Operable** | Prometheus metrics (lag, retained WAL, latency, DLQ), health/readiness, pause/resume, Grafana dashboard, alert rules, graceful shutdown. |
| **Extensible** | Sinks, transformers, checkpoint and DLQ stores are small interfaces with a plugin registry. |
| **Privacy** | Built-in column masking (HMAC hash / redact / null) and column dropping. |

## Quick start (Docker)

```bash
docker compose -f deploy/compose.yml --profile demo up --build
```

This starts Postgres (`wal_level=logical`), Redis, walflow, Prometheus and Grafana, plus a demo that
streams cloud-cost rows and flags anomalies.

- Grafana: <http://localhost:3000> (dashboard "walflow overview")
- walflow API: <http://localhost:8080/status> (header `Authorization: Bearer dev-token`)
- See the stream: `docker compose -f deploy/compose.yml logs -f demo-consumer`

Produce your own changes:

```bash
docker compose -f deploy/compose.yml exec postgres psql -U postgres app \
  -c "UPDATE customers SET plan='enterprise' WHERE id=2"
docker compose -f deploy/compose.yml exec redis redis-cli XREVRANGE walflow.public.customers + - COUNT 1
```

## Quick start (local, no Docker)

```bash
pip install -e ".[dev]"
scripts/local-infra.sh start          # throwaway Postgres (wal_level=logical) on :5433 + Redis on :6380
cp config/walflow.example.yaml walflow.yaml   # edit source.dsn, tables, sinks
walflow check -c walflow.yaml         # preflight: tells you exactly what is missing in Postgres
walflow run   -c walflow.yaml
```

Your Postgres needs `wal_level=logical`, a role with `REPLICATION`, and a primary key (or a configured
`key_columns` + `REPLICA IDENTITY FULL`) on every captured table. `walflow check` verifies all of it.

## Event format

```json
{
  "id": "0/16B3A58:3",
  "op": "u",
  "source": {"schema": "public", "table": "orders", "lsn": "0/16B3A58", "txid": 7421,
             "commit_ts": "2026-11-22T14:23:10.512+00:00", "snapshot": false},
  "key": {"id": 42},
  "before": {"id": 42, "status": "new"},
  "after":  {"id": 42, "status": "paid", "total": "99.50"},
  "unchanged": [],
  "schema_version": 2,
  "ts_ms": 1795400000000
}
```

`op`: `c` create, `u` update, `d` delete, `r` snapshot read, `t` truncate. `before` is the old row when the
table has `REPLICA IDENTITY FULL`, otherwise only the old key (or nothing). `numeric` values are strings
(no precision loss); `unchanged` lists TOASTed columns an UPDATE did not touch (their values are not in
the log). Consumers should treat `id` as an idempotency key.

## Delivery guarantees

| Property | Guarantee |
|---|---|
| Delivery | **At-least-once.** After a crash some events are redelivered, never lost. |
| Duplicates | Same event => same `id`. Redis sink drops repeats; others should de-duplicate by `id`. |
| Ordering | Per row key, in commit order. Not across different keys or tables. |
| Transactions | Events of one transaction share a commit LSN; seq gives their order. Only committed data is ever sent. |
| Poison events | Isolated and dead-lettered (`failure_policy: dlq`), or retried forever (`block`) to keep strict order. |

Full reasoning, including the failure matrix: [docs/DELIVERY_GUARANTEES.md](docs/DELIVERY_GUARANTEES.md).

## Architecture in one minute

1. A **reader thread** (psycopg2, blocking) streams `pgoutput` messages and feeds the asyncio loop through a bounded queue.
2. The **decoder** turns bytes into `Begin / Event / Commit` items, tracking relation schemas and versions.
3. **Transformers** filter, drop or mask columns.
4. Each **sink pipeline** hash-partitions events by key into bounded queues; one worker per partition delivers in order with retries.
5. The **ack tracker** keeps transactions in commit order and computes the highest LSN for which *everything* before it is delivered.
6. That LSN is sent back to Postgres (so it can recycle WAL) and checkpointed.

Details and diagrams: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Why each choice was made: [docs/DESIGN_DECISIONS.md](docs/DESIGN_DECISIONS.md).

## Configuration

One YAML file plus `WALFLOW_*` environment overrides. The fully commented reference is
[config/walflow.example.yaml](config/walflow.example.yaml). Minimal example:

```yaml
source:
  dsn: "${WALFLOW_PG_DSN}"
  tables: [public.orders, public.customers]
checkpoint: {type: redis, url: "redis://localhost:6379/0"}
transformers:
  - {type: mask_columns, options: {columns: {"public.customers": ["email"]}, mode: hash, salt: "${SALT}"}}
sinks:
  - {name: hooks, type: webhook, tables: ["public.orders"], options: {url: "https://example.com/hook", secret: "${SECRET}"}}
  - {name: streams, type: redis_stream, options: {url: "redis://localhost:6379/0"}}
```

## CLI and admin API

```
walflow run -c walflow.yaml [--resnapshot]   start streaming
walflow check -c walflow.yaml                preflight the source database
walflow drop-slot -c walflow.yaml            drop the slot (stops WAL retention)
walflow show-config -c walflow.yaml          effective config, secrets redacted
```

`GET /health` `GET /ready` `GET /metrics` `GET /status` `GET /schemas` `POST /pause` `POST /resume`
`GET /dlq` `POST /dlq/replay` `POST /dlq/purge` (all but the first three require the bearer token when one is configured).

## Testing

```bash
scripts/local-infra.sh start     # or: docker compose -f deploy/compose.test.yml up -d
pytest                            # 120+ tests: unit, integration (real Postgres + Redis), chaos
ruff check . && mypy src          # lint and strict typing
```

- **Protocol tests** build raw `pgoutput` bytes per the PostgreSQL spec and check the decoder.
- **Property-based tests** (Hypothesis) check the ack tracker under random acknowledgement orders.
- **Integration tests** run the real engine against real Postgres and Redis: DDL mid-stream, TOAST, replica identity, truncate, reconnect after the walsender is killed, backpressure, lost slot, interrupted snapshot.
- **The snapshot handoff test** writes concurrently during the snapshot and asserts that folding all events reproduces the table exactly.
- **The chaos test** `kill -9`s the engine repeatedly under write load and asserts nothing is lost. It was validated by *mutation*: with the ack logic deliberately broken, it fails.

Details: [docs/TESTING.md](docs/TESTING.md).

## Performance

Measured on a **single shared vCPU** (Postgres, Redis and walflow on the same machine), Python 3.12:

| Scenario | Result |
|---|---|
| Backlog drain, null sink, 100-row transactions | ~54,000 events/s |
| Backlog drain, null sink, 1-row transactions | ~33,000 events/s |
| Backlog drain, Redis Streams sink (atomic dedupe) | ~15,800 events/s |
| Steady 200 commits/s, commit → sink ack | p50 0.5 ms, p95 0.7 ms, p99 1.2 ms |

These are localhost numbers with no network latency, shown to characterise the engine, not to promise
production figures. Method and caveats: [docs/BENCHMARKS.md](docs/BENCHMARKS.md). Reproduce with `python benchmarks/bench.py`.

## Limitations (honest list)

- **One consumer per slot**, no built-in HA/leader election. Run one instance per slot; use your orchestrator for restarts.
- **Single process** (Python GIL). Scale out by running several pipelines on disjoint table sets / slots.
- **Initial snapshot is not resumable**: an interrupted snapshot restarts from scratch (detected automatically). A re-snapshot means consumers must treat `r` events as upserts and may need to clear state.
- **No replay from an arbitrary LSN**: once an LSN is acknowledged, Postgres discards that WAL. DLQ replay exists; event-log replay is a roadmap item (retain a Redis Stream and re-read it).
- **DDL is not emitted as events**, only reflected in `schema_version` and in the changed columns.
- **Logical decoding limits**: only committed, row-level changes of captured tables; sequences and large objects are not replicated.
- **Postgres failover**: logical slots are not copied to standbys before PostgreSQL 17 (and need the `failover` option there, which walflow does not set). After a failover, re-snapshot.
- A transaction is sent by Postgres only after it commits (protocol v1), so extremely large transactions add latency and server-side memory/disk (`logical_decoding_work_mem`).

## Project layout

```
src/walflow/
  core/        event model, LSN helpers, errors, the four extension interfaces
  source/      pgoutput decoder, schema registry, replication reader, snapshotter, slot + admin ops
  pipeline/    ack tracker, per-sink dispatcher, resilience (backoff/breaker), transformers, engine
  sinks/       webhook, redis_stream, file, memory/null + registry
  checkpoint/  redis, file, memory          dlq/  redis, memory
  api/         FastAPI admin app            observability/  metrics, logging
  config.py    pydantic settings            cli.py          typer CLI
tests/         unit/  integration/  chaos/
deploy/        Dockerfile, compose, Prometheus rules, Grafana dashboard
docs/          architecture, guarantees, decisions, operations, deployment, testing, benchmarks, interview guide
examples/      FinOps anomaly demo, signature-verifying webhook receiver
```

## License

MIT
