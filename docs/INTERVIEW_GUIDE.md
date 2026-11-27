# Interview guide: learn walflow in an evening

Read in this order. Everything here is grounded in the code and tests in this repository.

## 1. The 60-second pitch

> "Applications often write to a database and then update a cache or another service. If the second write fails, the
> systems drift apart, the dual-write problem. I built **walflow**, a Change Data Capture engine for PostgreSQL. It
> reads the write-ahead log through logical replication, decodes the binary `pgoutput` protocol myself, and delivers
> every committed change at-least-once, ordered per row, to webhooks, Redis Streams or files. The interesting part is
> correctness: it only acknowledges a WAL position to Postgres after *every* earlier event is delivered, which I verified
> with property-based tests and a `kill -9` chaos test."

## 2. Concepts you must be able to explain

| Concept | One-line explanation | Where in code |
|---|---|---|
| **WAL** | Postgres writes every change to a sequential log before applying it; it is how crash recovery and replication work. | n/a |
| **LSN** | A 64-bit byte position in the WAL (`16/B374D848`). Totally ordered. | `core/lsn.py` |
| **Logical decoding** | Postgres can turn WAL into row-level changes through an *output plugin*. | `source/reader.py` |
| **pgoutput** | The built-in plugin's binary format (Begin, Relation, Insert, Update, Delete, Truncate, Commit). | `source/pgoutput.py` |
| **Publication** | Server-side list of tables whose changes are published. | `source/admin.py::ensure_publication` |
| **Replication slot** | Server-side bookmark: "this consumer has processed up to X; keep WAL after X". Survives restarts. **Also the disk-fill risk.** | `source/slots.py` |
| **Replica identity** | What the old row image contains for UPDATE/DELETE: primary key (default), full row, or nothing. | `schema.py`, docs |
| **TOAST** | Large values stored out of line; unchanged ones are not re-sent in the log, so we report them as `unchanged`. | `pgoutput.py::_tuple` |
| **Exported snapshot** | Slot creation returns a snapshot of the DB as of the slot's start point, so a table copy joins the stream exactly. | `slots.py`, `snapshot.py` |
| **At-least-once** | Never lose, may repeat. Exactly-once across systems needs the sink's help (idempotency). | `docs/DELIVERY_GUARANTEES.md` |
| **Low watermark** | Highest position such that everything before it is done. Basis of the ack tracker. | `pipeline/ack_tracker.py` |
| **Backpressure** | Slow consumer ⇒ bounded queues fill ⇒ producer blocks ⇒ upstream retains data. | `dispatcher.py`, `reader.py` |
| **Circuit breaker** | After repeated failures stop calling a dead dependency; probe once to recover. | `pipeline/resilience.py` |
| **Dead-letter queue** | Where undeliverable events go so nothing is silently dropped. | `dlq/`, `dispatcher.py::_dead_letter` |

## 3. Code tour (30 minutes)

1. `core/events.py`: the envelope and the deterministic `id`.
2. `source/pgoutput.py`: read `decode()` and `_update()`; run `tests/unit/test_pgoutput.py` to see the bytes.
3. `pipeline/ack_tracker.py`: 100 lines; the most important file. Then `tests/unit/test_ack_tracker.py`.
4. `pipeline/dispatcher.py`: `partition_index`, `_worker`, `_process`, `_send`.
5. `pipeline/engine.py`: `_prepare_source` (startup decisions), `_handle_batch`, `_stream_loop`, `_shutdown`.
6. `source/reader.py`: the thread↔asyncio bridge (`_pump`, `_handoff`, `_feedback`).
7. `tests/chaos/test_crash_recovery.py` and `docs/TESTING.md` (the mutation story).

## 4. Questions you will be asked (and strong answers)

**What problem does CDC solve compared with polling or triggers?**
Polling misses deletes and intermediate states and adds load; triggers add write latency and coupling inside the transaction. Reading the WAL is asynchronous, complete (inserts, updates, deletes, in commit order) and adds almost no load to the primary.

**What happens if your consumer crashes mid-stream?**
Postgres still holds the unacknowledged WAL for the slot. On restart we resume from the slot's confirmed position, so nothing is lost; events delivered but not yet acknowledged are sent again, which is why event ids are deterministic and sinks de-duplicate.

**How do you avoid losing events when acknowledgements arrive out of order?**
The ack tracker keeps transactions in commit order and only advances the safe LSN across a *prefix* of fully-delivered transactions. A gap blocks everything after it. I property-tested it against a model on random orders.

**Is it exactly-once?**
No, at-least-once with stable ids; that gives effectively-once when the sink de-duplicates (the Redis sink does, atomically with a Lua script). True exactly-once across independent systems requires transactional participation of the sink.

**How do you keep ordering while processing in parallel?**
Hash the row key to a partition; each partition has exactly one worker, so same-key events are never concurrent and never reordered. Across keys there is no ordering, like Kafka partitions.

**What if one event is poison (receiver always rejects it)?**
Permanent errors are isolated from their batch and dead-lettered, and the LSN advances so one bad event cannot stall the pipeline. `failure_policy: block` is available when strict order matters more than liveness.

**How does the initial snapshot join the stream without gaps or duplicates?**
`CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT` gives an LSN and a snapshot atomically. I read tables in a REPEATABLE READ transaction that adopts that snapshot, then stream from that LSN. There is a test that writes concurrently and checks the folded events equal the table.

**What is the biggest operational risk?**
An abandoned or stuck slot makes Postgres retain WAL and fill the disk. I expose `slot_retained_wal_bytes` and lag, ship alert rules, recommend `max_slot_wal_keep_size`, and detect a lost slot at startup instead of silently continuing.

**Why Python, and why a thread?**
Psycopg2 has the replication stream API but is blocking, so the stream runs in one thread and crosses into asyncio through a bounded queue, which also gives me backpressure. Throughput is measured, not assumed: ~54k events/s drain on one shared vCPU; for more, run several pipelines.

**How did you test the hard parts?**
Byte-level protocol tests, property-based tests for the tracker, integration tests against real Postgres/Redis, and a chaos test that `kill -9`s the process under load. I validated the chaos test by sabotaging the ack logic; the first version didn't catch it, so I made the sink slow to create a real backlog, and then it did.

**What would you do differently / what's missing?**
Event-log replay from an arbitrary point, a resumable snapshot, HA via leader election, a Kafka sink, streaming of large in-progress transactions (protocol v2+), and handling Postgres 17 failover slots. (All listed in the README limitations.)

**Why did you not use explicit Redis stream IDs for idempotency?**
Partitions deliver concurrently, so an older LSN can arrive after a newer one; Redis rejects non-increasing IDs, which would drop a new event as a "duplicate". The dedupe-marker script has no ordering assumption, and a test pins this behaviour.

**What does `REPLICA IDENTITY` change?**
It decides how much of the *old* row is logged for UPDATE/DELETE. Default logs only the primary key, so `before` is just the key; `FULL` logs the whole old row (more WAL, full before-images). Tables without a key must be `FULL` (or have a configured `key_columns`).

**What are LSNs used for here?**
As the position to resume from, as the acknowledgement watermark, and (with an index inside the transaction) as the deterministic event id.

**How do you handle schema changes?**
Postgres re-sends a Relation message after DDL. I fingerprint the columns, bump a per-table `schema_version` (persisted across restarts) and attach it to every event; new columns just appear in `after`.

## 5. Live demo script (5 minutes)

1. `docker compose -f deploy/compose.yml --profile demo up --build` (or the local steps in the README).
2. Open Grafana → "walflow overview": show throughput, lag, latency.
3. `docker compose logs -f demo-consumer`: anomalies appear as spikes are injected.
4. In `psql`: `UPDATE customers SET plan='enterprise' WHERE id=2;` then `XREVRANGE walflow.public.customers + - COUNT 1`: show the event and the hashed email.
5. `docker kill -s KILL <walflow container>` while the generator runs, restart it, show the consumer continues with no gap (and the dedupe).
6. `curl -H 'Authorization: Bearer dev-token' localhost:8080/status`: show LSNs and circuit state.

## 6. Resume bullets (use your own re-measured numbers)

- Built **walflow**, a PostgreSQL Change Data Capture engine in Python/asyncio that decodes the `pgoutput` logical-replication protocol and streams committed changes to webhooks, Redis Streams and files with **at-least-once delivery and per-key ordering**.
- Designed an **LSN low-watermark acknowledgement tracker** so the replication slot advances only after every prior event is delivered; verified with property-based tests and a **`kill -9` chaos suite** (mutation-checked) showing zero event loss.
- Implemented a **gap-free snapshot-to-stream handoff** (exported slot snapshots), bounded-queue **backpressure**, retries with jittered backoff, a circuit breaker and a dead-letter queue with replay.
- Shipped production tooling: Prometheus metrics and Grafana dashboard, health/readiness API, Docker Compose stack, CI, and 120+ tests (`mypy --strict` clean). Drained a **~54k events/s** backlog on a single shared vCPU; **p99 1.2 ms** commit-to-delivery on localhost at 200 tx/s.

Keep the claims you can defend: re-run `python benchmarks/bench.py` on your machine and quote *those* figures, and say "localhost" when asked.
