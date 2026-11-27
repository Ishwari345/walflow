"""Chaos test: SIGKILL the engine process repeatedly while a writer hammers the database.

What must hold after every crash/restart cycle:
  1. NO LOSS: folding the delivered events reproduces the table exactly.
  2. Duplicates are allowed (at-least-once) and are harmless because event ids are stable.
"""

import json
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
import yaml

from tests.conftest import reconstruct
from walflow.core.events import Event

pytestmark = [pytest.mark.chaos, pytest.mark.integration]


def read_events(path: Path) -> list[Event]:
    events: list[Event] = []
    if not path.exists():
        return events
    for line in path.read_text().splitlines():
        try:
            events.append(Event.from_json(line))
        except (
            Exception
        ):  # a torn last line from kill -9: that batch was never acknowledged, it will be resent
            continue
    return events


def test_no_event_is_lost_across_kill_9_cycles(env, tmp_path):
    t = env.create_items_table()
    env.sql(f"INSERT INTO {t} SELECT g, 'seed', g FROM generate_series(1, 500) g")
    out, ckpt = tmp_path / "events.jsonl", tmp_path / "ckpt.json"
    cfg = tmp_path / "walflow.yaml"
    cfg.write_text(yaml.safe_dump({
        "pipeline": env.pipeline,
        "source": {"dsn": env.dsn, "slot": env.slot, "publication": env.pub, "tables": [f"public.{t}"]},
        "checkpoint": {"type": "file", "path": str(ckpt)},
        "dlq": {"type": "memory"},
        "sinks": [{"name": "file", "type": "slow_file", "options": {"path": str(out)}}],
        "engine": {"partitions": 4, "checkpoint_interval": 0.2, "status_interval": 0.2, "monitor_interval": 1},
        "api": {"enabled": False},
        "logging": {"level": "WARNING", "json": True},
    }))  # fmt: skip

    def spawn() -> subprocess.Popen[bytes]:
        return subprocess.Popen(
            [sys.executable, str(Path(__file__).with_name("slow_runner.py")), str(cfg)], env={**os.environ}
        )

    rng = random.Random(1234)
    next_id = [10_000]

    def write_some(seconds: float) -> None:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            roll = rng.random()
            if roll < 0.5:
                next_id[0] += 1
                env.sql(f"INSERT INTO {t} VALUES ({next_id[0]}, 'w', {rng.randint(0, 99)})")
            elif roll < 0.9:
                env.sql(f"UPDATE {t} SET qty = qty + 1, name = 'u' WHERE id = {rng.randint(1, 500)}")
            else:
                env.sql(f"DELETE FROM {t} WHERE id = {rng.randint(1, 500)}")

    proc = spawn()
    try:
        # wait for the initial snapshot to finish before we start killing things
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if ckpt.exists() and json.loads(ckpt.read_text()).get("phase") == "streaming":
                break
            time.sleep(0.1)
        else:
            pytest.fail("engine never finished the initial snapshot")

        for _ in range(4):
            write_some(1.2)
            proc.send_signal(signal.SIGKILL)  # no cleanup, no final ack, possibly mid-write
            proc.wait()
            write_some(0.4)  # changes made while the engine is dead
            proc = spawn()
        write_some(0.8)

        expected = {
            (("id", r[0]),): {"id": r[0], "name": r[1], "qty": r[2]}
            for r in env.sql(f"SELECT id,name,qty FROM {t}")
        }
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if reconstruct(read_events(out)) == expected:
                break
            time.sleep(0.25)
        events = read_events(out)
        assert reconstruct(events) == expected, "events were LOST across crashes"

        dupes = len(events) - len({e.id for e in events})
        print(
            f"\nchaos: {len(events)} events delivered, {dupes} duplicate redeliveries after crashes (allowed)"
        )

        proc.send_signal(signal.SIGTERM)  # graceful stop must exit cleanly
        assert proc.wait(timeout=20) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
