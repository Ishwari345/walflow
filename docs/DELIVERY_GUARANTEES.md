# Delivery guarantees

## Statement

* **No loss.** Every change committed to a captured table (after the slot is created / the snapshot taken)
  is delivered to every matching sink, or parked in the dead-letter queue with its error.
* **At-least-once.** After a crash or reconnect, events since the last acknowledged LSN are sent again.
* **Per-key order.** For one (table, key) events are delivered in commit order.
* **Stable identity.** `event.id = <commit LSN>:<index in transaction>` is identical on every redelivery.

It is **not exactly-once**. Exactly-once delivery across two independent systems is impossible without the
sink participating; instead walflow gives *effectively-once* where the sink can de-duplicate (Redis sink does,
atomically; webhook receivers should key on `X-Walflow-Event-Id`).

## Why there is no loss: the acknowledgement invariant

Postgres only asks "what is the highest LSN you have durably processed?". We answer with `safe_lsn`, defined as
the end LSN of the longest prefix of committed transactions whose events are all acknowledged by all sinks.
A gap anywhere blocks everything after it (`tests/unit/test_ack_tracker.py` checks this against a model over
random acknowledgement orders). Therefore, at any crash, everything *not yet delivered* is above the
acknowledged LSN and will be replayed by the slot.

Order of operations that keeps this true: deliver → ack in tracker → (later) report LSN to Postgres → (later) checkpoint.
Crashing between any two steps can only cause *redelivery*, never loss.

## Snapshot → stream handoff

`CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT` returns a consistent point `C` and a snapshot name atomically.
We read the tables under that snapshot (state as of exactly `C`), then stream from `C`. Rows committed
before `C` appear only in the snapshot; after `C` only in the stream. The snapshot is fully delivered before
streaming starts, so a key's `r` event always precedes its later changes.
`test_snapshot_to_stream_handoff_has_no_gaps_under_concurrent_writes` verifies the fold of all events equals the table.

## Ordering and its limits

Within a sink, an event goes to partition `crc32(table|key) % N`; each partition has a single worker.
Therefore two events for the same key are never processed concurrently and never reordered by retries
of *other* events. Caveats:

| Situation | Effect |
|---|---|
| `failure_policy: dlq` and an event is dead-lettered | Later events for that key continue; a replay of the dead letter arrives out of order. Use `block` if strict per-key order matters more than liveness. |
| Primary key is updated | The event key is the *new* key, so it may land in a different partition than the old key's events. |
| `partitions` changed between runs | Events already in flight were partitioned under the old value; ordering may be briefly violated across the restart boundary (duplicates are replayed in commit order within each new partition). |
| Different tables / different keys | No ordering guarantee (same as Kafka across partitions). |
| `REPLICA IDENTITY FULL` without `key_columns` | The "key" is the whole old row, so updates change the key; set `key_columns`. |

## Failure matrix

| What fails | What happens | Loss? | Duplicates? |
|---|---|---|---|
| walflow killed (`kill -9`) | Restart resumes from slot's confirmed LSN | No | Possible (in-flight at crash) |
| Replication connection drops | Drain in-flight, discard half-read transaction, reconnect with backoff | No | Possible |
| Sink temporarily down | Backoff + circuit breaker; reader slows via backpressure; Postgres retains WAL | No | No |
| Sink permanently rejects one event | Event isolated from its batch, dead-lettered, LSN advances | No (in DLQ) | No |
| Redis (checkpoint/DLQ) down | Checkpoint saves fail softly (slot is authoritative); DLQ writes retry forever | No | No |
| Postgres restarts | Reader fails, reconnects | No | Possible |
| Replication slot dropped | Detected at startup: `SlotLostError`; needs `--resnapshot` | **Yes, until re-snapshot** | n/a |
| Crash during initial snapshot | Detected (phase=snapshotting); slot dropped, snapshot redone | No | Snapshot rows re-emitted |
| Disk full on Postgres because the slot pins WAL | You must alert on `walflow_slot_retained_wal_bytes`; use `max_slot_wal_keep_size` | Slot may be invalidated | n/a |
| Sink worker task crashes (bug) | Engine fails fast and exits non-zero; restart resumes safely | No | Possible |

## What consumers must do

1. De-duplicate on `id` (or make the write idempotent, e.g. `INSERT … ON CONFLICT`).
2. Treat `r` (snapshot) events as upserts.
3. Apply events for a key in the order received.
4. Expect `unchanged` columns on updates (TOAST) and merge with existing state.
