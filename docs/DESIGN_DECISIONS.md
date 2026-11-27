# Design decisions

Each entry: the choice, the alternatives, and the trade-off. These are the answers to "why did you…?".

### 1. Python + asyncio, replication in a thread
*Chosen:* psycopg2 for the replication stream in one thread, everything else in asyncio.
*Alternatives:* asyncpg (no replication-protocol support), psycopg3 (no replication-stream API at the time of writing, as far as I know), Go/Rust (faster, but you asked for Python; and the point here is correctness).
*Trade-off:* a thread boundary and a GIL-bound single process. Throughput is measured honestly rather than assumed; scale by running multiple pipelines.

### 2. Write the `pgoutput` decoder myself
*Alternatives:* `wal2json`/`test_decoding` (text, need a server-side plugin install), Debezium.
*Why:* `pgoutput` ships with Postgres (works on managed services), is the format Postgres itself uses for logical replication, and decoding it is the technical depth of the project. Unit-tested against byte fixtures built from the spec.

### 3. Low-watermark ack tracker instead of per-event commits
Acknowledging an LSN is a *prefix* statement; deliveries finish out of order. A tracker over transactions in commit order is the minimal structure that is provably safe, and cheap (O(1) amortised). Property-tested.

### 4. One pipeline per sink (own queues, retries, breaker)
A slow or dead sink must not stall healthy ones' *retry state*. Cost: the slowest sink still sets the pace for the reader (it holds the slot back), which is the correct, safe behaviour.

### 5. Hash partitioning for ordering
Same trade as Kafka: ordering per key, parallelism across keys. A single worker per partition makes ordering a structural property rather than something locks must enforce.

### 6. Bounded queues = backpressure
Unbounded buffering converts a slow sink into an out-of-memory crash. Bounded queues push the problem back to Postgres (which holds WAL), where it is visible in metrics and bounded by `max_slot_wal_keep_size`.

### 7. Slot is the source of truth; checkpoint store is advisory
Postgres already persists the slot position transactionally. The checkpoint adds what it cannot know: snapshot phase, schema versions, and "we had a slot once" (to detect loss). It is deliberately **not** stored in the source database, where each write would itself generate WAL.

### 8. Redis sink: atomic Lua dedupe marker, not explicit stream ids
Using `XADD stream <lsn>-<seq>` for idempotency looks elegant but is **wrong** here: partitions deliver in parallel so an older LSN can arrive after a newer one, and Redis would reject it as a duplicate, silently dropping a *new* event. The marker (`SET NX EX` + `XADD` in one script) has no ordering assumption. Cost: one short-lived key per event (`dedupe_ttl`, 0 disables). Covered by `test_redis_sink_out_of_order_arrival_never_drops_a_new_event`.

### 9. Retry policy: equal-jitter exponential backoff + circuit breaker + `Retry-After`
Jitter prevents synchronized retry storms across partitions; the breaker stops burning retry budget during an outage (callers *wait*, they don't fail); `Retry-After` respects the receiver's own signal.

### 10. Poison-message isolation and `failure_policy`
When a batch fails permanently the worker redelivers its events one by one so good events still land, and only the bad one is dead-lettered. `dlq` favours liveness; `block` favours strict ordering. This is an explicit, documented choice rather than a hidden default.

### 11. Protocol v1 (transactions arrive on commit)
Simplest correct model: only committed data, no rollback handling in the consumer. Cost: very large transactions are decoded fully server-side first. Streaming protocol (v2+) is a possible extension.

### 12. Pydantic for config/API, dataclass for events
Config is validated once at startup (rich errors); events are created per row on the hot path, where a slotted dataclass is far cheaper than a validated model.

### 13. Values stay text-faithful
`numeric`, timestamps, uuids stay strings (as Postgres prints them) so nothing is silently rounded or reinterpreted. Only ints, floats, bools and JSON are converted. Both the snapshot (`col::text`) and the stream use the same decoder and the same session settings (UTC, ISO dates), so a row looks identical either way.

### 14. Fail fast on internal errors
If a sink worker task dies unexpectedly the engine exits non-zero instead of silently stalling; because the design is at-least-once, an orchestrator restart is always safe.
