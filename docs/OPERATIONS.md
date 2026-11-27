# Operations runbook

## 1. Prerequisites on PostgreSQL

| Requirement | How |
|---|---|
| `wal_level = logical` | `ALTER SYSTEM SET wal_level = logical;` then **restart** |
| Enough slots / senders | `max_replication_slots`, `max_wal_senders` ≥ number of pipelines + 1 |
| A replication role | `CREATE ROLE walflow LOGIN REPLICATION PASSWORD '…';` |
| Read access (for the snapshot) | `GRANT SELECT ON ALL TABLES IN SCHEMA public TO walflow;` |
| Every table has a primary key | Or configure `key_columns` + `replica_identity: full` |
| Safety valve | `max_slot_wal_keep_size = 20GB` (or what your disk allows) |

`walflow check -c walflow.yaml` verifies all of this and says what is missing.

**Least privilege:** creating a publication needs table ownership (or superuser). Have a DBA run
`CREATE PUBLICATION walflow_pub FOR TABLE …` once and set `source.manage_publication: false`.
Likewise `replica_identity:` in the config runs `ALTER TABLE` and needs ownership; apply it yourself otherwise.

**Managed services** (per provider documentation; not tested by this project): RDS/Aurora set
`rds.logical_replication = 1` and grant `rds_replication`; Cloud SQL needs the `cloudsql.logical_decoding` flag;
Azure needs `wal_level=logical` and the REPLICATION attribute on the role.

## 2. The one operational risk: an abandoned slot pins WAL

A replication slot makes Postgres keep all WAL the consumer has not acknowledged. If walflow is down for days
(or a sink is stuck), WAL accumulates and can fill the database disk. Defences, in order:

1. **Alert** on `walflow_slot_retained_wal_bytes` and `walflow_reader_connected == 0` (rules in `deploy/prometheus/alerts.yml`).
2. Set `max_slot_wal_keep_size`: Postgres then invalidates the slot instead of filling the disk. walflow reports
   `SlotLostError` on the next start; recover with `walflow run --resnapshot`.
3. If you decommission a pipeline, **drop its slot**: `walflow drop-slot -c walflow.yaml --yes`.

## 3. Monitoring

| Signal | Metric | Meaning |
|---|---|---|
| Connected | `walflow_reader_connected` | 0 = not streaming |
| Lag | `walflow_replication_lag_bytes` | database WAL end − acknowledged position |
| Disk risk | `walflow_slot_retained_wal_bytes` | WAL pinned by the slot |
| Latency | `walflow_end_to_end_latency_seconds` | commit → sink ack (needs synced clocks) |
| Pressure | `walflow_queue_depth`, `walflow_in_flight_events` | persistent growth = sink slower than the database |
| Failures | `walflow_delivery_failures_total`, `_retries_total`, `_dead_lettered_total` | |
| Breaker | `walflow_circuit_state` | 2 = open |
| DLQ | `walflow_dlq_size` | should be 0 |

## 4. Incident playbook

**Stream disconnected / lag growing.** `GET /status` → check `state`, `connected`, sink `circuit`. Look at logs for
`stream_failed_will_reconnect` (Postgres unreachable? slot active elsewhere: only one consumer per slot).

**Sink down.** Nothing to do; the breaker opens, workers wait, the reader slows, Postgres retains WAL.
Watch retained WAL; if the outage will be long, consider `POST /pause`-ing nothing (it makes it worse) and instead
restoring the sink. With `failure_policy: dlq`, events are parked after `max_attempts` and flow continues.

**DLQ not empty.** `GET /dlq` shows sink, error, attempts and the event. Fix the cause (receiver bug, bad data), then
`POST /dlq/replay` (all or `{"ids": [...]}`). Replay does not preserve per-key order relative to live traffic.

**`SlotLostError`.** The slot vanished (dropped, invalidated by `max_slot_wal_keep_size`, failover). Changes since
the last checkpoint are gone. Run `walflow run --resnapshot`; consumers must treat `r` events as upserts and may
need to clear derived state first.

**Changing the captured table set.** Edit `source.tables`; on the next start walflow alters the publication. New tables are
not snapshotted automatically (the snapshot only runs for a brand-new slot): backfill them separately or use `--resnapshot`.

**Schema change.** `ALTER TABLE` is handled live; `schema_version` increments. Dropping/renaming a column is visible to
consumers as a changed event shape: coordinate with them first.

**Upgrading walflow.** Stop gracefully (`SIGTERM`; it drains in-flight events, up to `engine.drain_timeout`), deploy, start.
Because delivery is at-least-once, an ungraceful stop is also safe (duplicates only).

## 5. Tuning

| Symptom | Knob |
|---|---|
| Sink is fast, CPU idle, throughput low | `engine.partitions` ↑, sink `max_batch_size` (code) |
| Memory growth | lower `engine.partition_queue_size` (bounds in-flight events: partitions × queue size × sinks) |
| Higher end-to-end latency at low load | check sink latency first; walflow itself adds ~1 ms |
| Frequent duplicates after restarts | lower `engine.checkpoint_interval`, shut down gracefully |
| Huge transactions | `logical_decoding_work_mem` on Postgres |

## 6. Security

* Run as non-root (the image does). Keep `source.dsn` and tokens in environment variables / secret stores, never in git.
* Set `api.token`; expose `/metrics`, `/health`, `/ready` only to your monitoring network, or put the API behind a reverse proxy.
* Webhook receivers must verify `X-Walflow-Signature` (see `examples/webhook_receiver.py`) and the timestamp window.
* Use the `mask_columns` / `drop_columns` transformers so PII never leaves the database boundary.
* Use TLS for Postgres (`sslmode=require` in the DSN) and Redis (`rediss://`).
