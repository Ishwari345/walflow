# Changelog

## 1.0.0
- Logical replication reader with an in-house `pgoutput` v1 decoder (insert/update/delete/truncate, TOAST, schema versioning).
- At-least-once delivery with an LSN low-watermark ack tracker; idle WAL advancement.
- Consistent initial snapshot with exact snapshot-to-stream handoff; interrupted-snapshot and lost-slot detection.
- Per-sink hash-partitioned pipelines: per-key ordering, backpressure, batching, retries with jitter, circuit breaker, DLQ + replay.
- Sinks: webhook (HMAC-signed), Redis Streams (atomic dedupe), JSONL file. Transformers: table filter, drop/mask columns.
- Admin API, Prometheus metrics, Grafana dashboard, alert rules, CLI, Docker/Compose deployment, FinOps demo.
