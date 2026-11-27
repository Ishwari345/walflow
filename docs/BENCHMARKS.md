# Benchmarks

Reproduce: `python benchmarks/bench.py catchup --events 100000 --tx-size 100 --sink null`, etc.

**Environment:** Python 3.12.3, Linux, **1 vCPU shared by PostgreSQL 16, Redis 7, the benchmark client and walflow**,
localhost networking, `fsync=off` on Postgres. Treat these as a conservative floor for the engine itself and
*not* a production capacity figure.

## Method

* `catchup`: pause the engine, write N rows, resume, measure time until every event is acknowledged by the sink and
  the tracker is idle. This isolates decode → transform → partition → sink → ack from write speed.
* `latency`: single-row transactions at a fixed rate; latency = sink-ack wall time − Postgres commit timestamp
  (same machine, same clock).

## Results (one run each)

| Scenario | Events | Result |
|---|---|---|
| catchup, null sink, 100-row tx, 8 partitions | 100,000 | 1.85 s → **~53,900 events/s** |
| catchup, null sink, 1-row tx | 100,000 | 3.02 s → **~33,100 events/s** |
| catchup, Redis Streams sink (Lua dedupe per event), 100-row tx | 50,000 | 3.16 s → **~15,800 events/s** |
| latency, 200 commits/s for 15 s | 3,000 | p50 **0.5 ms**, p95 0.7 ms, p99 1.2 ms, max 2.3 ms |

## Reading the numbers

* The null-sink figure is the engine's ceiling on one core: decoding in pure Python, partitioning, queueing, ack bookkeeping.
  Smaller transactions cost more because every transaction adds Begin/Commit handling and tracker work.
* The Redis figure is bounded by one Lua script call per event plus network round trips; batches are pipelined.
* The latency figure excludes network time and any real sink's latency, and benefits from an otherwise idle machine.
  Over a real network add the round trips; with a webhook sink the receiver dominates.
* Single runs on a shared vCPU are noisy; run several times on your own hardware and quote your own numbers.
