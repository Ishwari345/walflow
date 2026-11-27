# Architecture

## Components and data flow

```
                       ┌────────────────────────── walflow process ────────────────────────────────┐
 PostgreSQL            │                                                                            │
 ┌──────────┐  START_  │  reader thread        asyncio event loop                                   │
 │   WAL    │  REPLI-  │  (psycopg2)                                                                │
 │  slot +  ├─CATION──►│  read_message ──batches──► Engine._handle_batch                            │
 │publication│         │       ▲   (bounded queue)      │                                           │
 └──────────┘          │       │                        ▼                                           │
                       │  status updates          PgOutputDecoder ─► Begin │ Event │ Commit        │
                       │  (confirmed LSN)               │                       │                   │
                       │       ▲                        ▼                       ▼                   │
                       │       │                 Transformers            AckTracker                 │
                       │       │              (filter/drop/mask)        (tx queue, low watermark)   │
                       │       │                        │                       ▲                   │
                       │       │                        ▼ fan-out               │ ack               │
                       │       │            ┌──── SinkPipeline "A" ────┐        │                   │
                       │       │            │ crc32(key) % N partitions│        │                   │
                       │       │            │ [q0][q1]...[qN-1] bounded│        │                   │
                       │       │            │  one worker per queue ───┼────────┘                   │
                       │       │            │ retry · breaker · batch  │──► Sink (webhook/redis/…)  │
                       │       │            └──────────┬───────────────┘                            │
                       │       │                  failure ▼                                         │
                       │       │             Dead-letter store                                      │
                       │       └── safe_lsn ◄── CheckpointStore (redis/file)                        │
                       │                                                                            │
                       │  FastAPI admin: /health /ready /metrics /status /pause /dlq …              │
                       └────────────────────────────────────────────────────────────────────────────┘
```

## Concurrency model

* **One reader thread.** psycopg2's replication API is blocking, so it lives in a dedicated thread. Messages
  cross into asyncio in batches via `run_coroutine_threadsafe(queue.put)` on a bounded `asyncio.Queue`.
  While blocked on a full queue the thread keeps sending status updates so the server does not time out.
* **One event loop** runs decoding, fan-out, all sink workers (one asyncio task per partition per sink),
  checkpointing, monitoring and the API. Sinks must therefore use async I/O.
* **Shared state is only touched on the loop**, except two integers read by the reader thread
  (`safe_lsn`, a plain `int`) and `idle_lsn`/`connected` written by it. Single reads/writes of ints are atomic in CPython.

## Startup state machine

```
 load checkpoint → preflight → ensure publication → build sinks
        │
        ▼
 slot missing?  ──yes──► phase=streaming & lsn>0 ?  ──yes──► SlotLostError (needs --resnapshot)
        │                         │no
        │                         ▼
        │              initial load: persist phase=snapshotting → CREATE_REPLICATION_SLOT … EXPORT_SNAPSHOT
        │              → copy tables inside that snapshot → drain all deliveries → phase=streaming
        │no
        ▼
 phase=snapshotting? ──yes──► drop slot, redo initial load  (crash during snapshot)
        │no
        ▼
 phase=new?          ──yes──► adopt the existing slot (warn)
        │no
        ▼
 resume streaming from the slot's confirmed_flush_lsn
```

The intent (`phase=snapshotting`) is persisted *before* the slot is created, so a crash between the two
steps is detected on restart rather than silently skipping the snapshot.

## The acknowledgement path

1. `Begin` → `tracker.begin()` registers a transaction (commit order = arrival order).
2. Each event surviving transformers adds one pending delivery per matching sink (`tracker.add`).
3. `Commit` → `tracker.commit(tx, end_lsn)`: the delivery count is now final.
4. A sink worker finishes an event (delivered **or** safely dead-lettered) → `tracker.ack`.
5. `safe_lsn` = `end_lsn` of the longest prefix of transactions that are committed with zero pending deliveries.
6. The reader thread reports `safe_lsn` to Postgres (`flush_lsn`); the checkpoint loop persists it.
7. When nothing is in flight, the server's reported WAL end is adopted too ("idle advancement"), so
   changes to tables we do not capture cannot pin WAL forever.

## Module map

| Module | Responsibility |
|---|---|
| `source/pgoutput.py` | Binary protocol → `TxBegin`/`Event`/`TxCommit` |
| `source/schema.py` | Relation cache, schema fingerprints and persisted versions |
| `source/reader.py` | Replication connection in a thread, batching, backpressure, feedback |
| `source/slots.py`, `snapshot.py` | Slot creation with exported snapshot; consistent table copy |
| `source/admin.py` | Preflight, publication and replica-identity management, slot info |
| `pipeline/ack_tracker.py` | Low-watermark LSN computation |
| `pipeline/dispatcher.py` | Per-sink partitioned queues, workers, retries, DLQ |
| `pipeline/resilience.py` | Backoff policy, circuit breaker |
| `pipeline/engine.py` | Orchestration, lifecycle, reconnects, checkpoints, shutdown |
| `sinks/`, `checkpoint/`, `dlq/` | Pluggable implementations behind small interfaces |
| `api/app.py`, `cli.py` | Operations surface |

## Extending

```python
from walflow.sinks.registry import register_sink
from walflow.core.interfaces import Sink

class MySink(Sink):
    async def send_batch(self, events): ...      # deliver all or raise Retryable/PermanentSinkError

@register_sink("my_sink")
def build(name, options): return MySink(name)
```

Then use `type: my_sink` in the config (import the module before the CLI starts, e.g. via a wrapper script, as
`tests/chaos/slow_runner.py` does).
