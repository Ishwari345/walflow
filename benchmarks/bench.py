"""Reproducible benchmarks for walflow.

    python benchmarks/bench.py catchup  --events 100000 --tx-size 100 --sink null
    python benchmarks/bench.py catchup  --events 50000  --sink redis
    python benchmarks/bench.py latency  --rate 200 --seconds 15

catchup : pause the engine, write N rows, resume, and time how long the backlog takes to drain.
          This isolates engine throughput (decode -> transform -> partition -> sink -> ack) from
          the speed at which the benchmark can write to Postgres.
latency : steady single-row commits at a fixed rate; reports commit -> sink-ack latency percentiles
          (needs Postgres and walflow on the same clock, true here).

Environment variables: BENCH_PG_DSN, BENCH_REDIS_URL (defaults match scripts/local-infra.sh).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import time
import uuid

import psycopg
import redis

from walflow.checkpoint.stores import MemoryCheckpointStore
from walflow.config import Settings
from walflow.core.events import Event
from walflow.dlq.stores import MemoryDeadLetterStore
from walflow.pipeline.engine import Engine
from walflow.sinks.memory import NullSink

PG_DSN = os.environ.get("BENCH_PG_DSN", "postgresql://postgres@127.0.0.1:5433/postgres")
REDIS_URL = os.environ.get("BENCH_REDIS_URL", "redis://127.0.0.1:6380/0")


class RecordingNullSink(NullSink):
    """Counts events and records commit->ack latency."""

    def __init__(self, name: str = "bench") -> None:
        super().__init__(name)
        self.latencies: list[float] = []

    async def send_batch(self, events: list[Event]) -> None:
        now = time.time()
        for e in events:
            if e.commit_ts is not None:
                self.latencies.append(now - e.commit_ts.timestamp())
        await super().send_batch(events)


def pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(len(s) * p))]


async def run(args: argparse.Namespace) -> dict[str, object]:
    sfx = uuid.uuid4().hex[:8]
    table, slot, pub = f"bench_{sfx}", f"bench_slot_{sfx}", f"bench_pub_{sfx}"
    conn = psycopg.connect(PG_DSN, autocommit=True)
    conn.execute(f"CREATE TABLE {table} (id bigint PRIMARY KEY, payload text, n int)")

    sink_cfg: dict[str, object] = {"name": "bench", "type": "null"}
    injected = {}
    if args.mode == "catchup" and args.sink == "redis":
        sink_cfg = {
            "name": "bench",
            "type": "redis_stream",
            "options": {"url": REDIS_URL, "prefix": f"bench{sfx}"},
        }
    else:
        injected = {"bench": RecordingNullSink("bench")}
    sink_cfg["retry"] = {"max_attempts": 3}

    settings = Settings.load(
        None,
        pipeline=f"bench{sfx}",
        source={
            "dsn": PG_DSN,
            "slot": slot,
            "publication": pub,
            "tables": [f"public.{table}"],
            "snapshot": "never",
        },
        checkpoint={"type": "memory"},
        dlq={"type": "memory"},
        sinks=[sink_cfg],
        engine={
            "partitions": args.partitions,
            "partition_queue_size": 2000,
            "checkpoint_interval": 1,
            "status_interval": 0.5,
        },
        api={"enabled": False},
    )
    engine = Engine(settings, sinks=injected, checkpoint=MemoryCheckpointStore(), dlq=MemoryDeadLetterStore())
    result: dict[str, object] = {}
    r = redis.Redis.from_url(REDIS_URL)
    try:
        await engine.start()
        await engine.wait_ready(30)
        sink = injected.get("bench")

        if args.mode == "catchup":
            engine.pause()
            n, tx = args.events, args.tx_size
            t_write = time.perf_counter()
            for lo in range(0, n, tx):
                conn.execute(
                    f"INSERT INTO {table} SELECT g, md5(g::text), g % 1000 FROM generate_series({lo + 1}, {min(lo + tx, n)}) g"
                )
            t_write = time.perf_counter() - t_write
            await asyncio.sleep(1.5)  # let the backlog land in the socket/queues
            t0 = time.perf_counter()
            engine.resume()
            while True:
                done = (
                    sink.count if sink else int(engine.metrics.events_delivered.labels("bench")._value.get())
                )  # type: ignore[union-attr]
                if done >= n and engine.tracker.pending_total == 0:
                    break
                await asyncio.sleep(0.02)
            dt = time.perf_counter() - t0
            result = {
                "scenario": f"catchup/{args.sink}", "events": n, "tx_size": tx, "partitions": args.partitions,
                "seconds": round(dt, 2), "events_per_sec": round(n / dt), "postgres_write_seconds": round(t_write, 2),
            }  # fmt: skip
        else:
            assert isinstance(sink, RecordingNullSink)
            interval = 1.0 / args.rate
            end = time.perf_counter() + args.seconds
            i = 0
            nxt = time.perf_counter()
            while time.perf_counter() < end:
                i += 1
                conn.execute(f"INSERT INTO {table} VALUES ({i}, 'x', {i})")
                nxt += interval
                await asyncio.sleep(max(0.0, nxt - time.perf_counter()))
            while sink.count < i:
                await asyncio.sleep(0.02)
            lat = [x * 1000 for x in sink.latencies]
            result = {
                "scenario": "latency", "target_rate_per_sec": args.rate, "events": i,
                "p50_ms": round(statistics.median(lat), 1), "p95_ms": round(pct(lat, 0.95), 1),
                "p99_ms": round(pct(lat, 0.99), 1), "max_ms": round(max(lat), 1),
            }  # fmt: skip
    finally:
        await engine.stop()
        conn.execute(
            "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=%s AND active_pid IS NOT NULL",
            (slot,),
        )
        for _ in range(20):
            try:
                conn.execute(
                    "SELECT pg_drop_replication_slot(%s) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=%s)",
                    (slot, slot),
                )
                break
            except psycopg.Error:
                time.sleep(0.1)
        conn.execute(f"DROP PUBLICATION IF EXISTS {pub}")
        conn.execute(f"DROP TABLE IF EXISTS {table}")
        for k in r.scan_iter(f"*{sfx}*"):
            r.delete(k)
        conn.close()
    return result


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["catchup", "latency"])
    ap.add_argument("--events", type=int, default=100_000)
    ap.add_argument("--tx-size", type=int, default=100)
    ap.add_argument("--sink", choices=["null", "redis"], default="null")
    ap.add_argument("--partitions", type=int, default=8)
    ap.add_argument("--rate", type=int, default=200)
    ap.add_argument("--seconds", type=int, default=15)
    args = ap.parse_args()
    out = asyncio.run(run(args))
    out["env"] = f"python {platform.python_version()}, {os.cpu_count()} vCPU, {platform.system()}"
    print(json.dumps(out))


if __name__ == "__main__":
    sys.exit(main())
