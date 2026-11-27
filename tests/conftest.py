"""Shared fixtures.

Integration tests need a PostgreSQL with ``wal_level=logical`` and a Redis. Point them at yours with

    WALFLOW_TEST_PG_DSN=postgresql://postgres@127.0.0.1:5433/postgres
    WALFLOW_TEST_REDIS_URL=redis://127.0.0.1:6380/0

(defaults shown; `docker compose -f deploy/compose.test.yml up -d` or `scripts/local-infra.sh start`
provides exactly that). When they are unreachable, integration tests are skipped, not failed.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import psycopg
import pytest
import redis

from walflow.config import Settings
from walflow.core.events import Event
from walflow.pipeline.engine import Engine

PG_DSN = os.environ.get("WALFLOW_TEST_PG_DSN", "postgresql://postgres@127.0.0.1:5433/postgres")
REDIS_URL = os.environ.get("WALFLOW_TEST_REDIS_URL", "redis://127.0.0.1:6380/0")


def _pg_ok() -> bool:
    try:
        with psycopg.connect(PG_DSN, connect_timeout=2) as c:
            return c.execute("SHOW wal_level").fetchone()[0] == "logical"  # type: ignore[index]
    except Exception:
        return False


def _redis_ok() -> bool:
    try:
        return bool(redis.Redis.from_url(REDIS_URL, socket_connect_timeout=1).ping())
    except Exception:
        return False


PG_AVAILABLE, REDIS_AVAILABLE = _pg_ok(), _redis_ok()


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    skip = pytest.mark.skip(reason="needs PostgreSQL (wal_level=logical) and Redis; see tests/conftest.py")
    for item in items:
        if "integration" in item.keywords or "chaos" in item.keywords:
            item.add_marker(pytest.mark.integration)
            if not (PG_AVAILABLE and REDIS_AVAILABLE):
                item.add_marker(skip)


@dataclass
class Env:
    dsn: str
    redis_url: str
    suffix: str
    tables: list[str] = field(default_factory=list)

    @property
    def slot(self) -> str:
        return f"wf_slot_{self.suffix}"

    @property
    def pub(self) -> str:
        return f"wf_pub_{self.suffix}"

    @property
    def pipeline(self) -> str:
        return f"t{self.suffix}"

    def table(self, base: str = "items") -> str:
        name = f"{base}_{self.suffix}"
        self.tables.append(name)
        return name

    def sql(self, query: str, *params: Any) -> list[tuple[Any, ...]]:
        with psycopg.connect(self.dsn, autocommit=True) as c:
            cur = c.execute(query, params or None)  # type: ignore[arg-type]
            return cur.fetchall() if cur.description else []

    def create_items_table(self, base: str = "items", extra_cols: str = "") -> str:
        t = self.table(base)
        self.sql(f"CREATE TABLE {t} (id int PRIMARY KEY, name text, qty int{extra_cols})")
        return t

    def slot_info(self) -> tuple[Any, ...] | None:
        rows = self.sql(
            "SELECT confirmed_flush_lsn::text, restart_lsn::text, active FROM pg_replication_slots WHERE slot_name=%s",
            self.slot,
        )
        return rows[0] if rows else None

    def settings(
        self,
        tables: list[str],
        sinks: list[dict[str, Any]] | None = None,
        **overrides: Any,
    ) -> Settings:
        data: dict[str, Any] = {
            "pipeline": self.pipeline,
            "source": {
                "dsn": self.dsn,
                "slot": self.slot,
                "publication": self.pub,
                "tables": [f"public.{t}" for t in tables],
                "snapshot": "initial",
            },
            "checkpoint": {"type": "memory"},
            "dlq": {"type": "memory"},
            "sinks": sinks or [{"name": "mem", "type": "memory"}],
            "engine": {
                "partitions": 4,
                "checkpoint_interval": 0.1,
                "status_interval": 0.1,
                "monitor_interval": 0.5,
                "reconnect_min_delay": 0.2,
                "drain_timeout": 5,
            },  # fmt: skip
            "api": {"enabled": False},
        }
        for k, v in overrides.items():
            if isinstance(v, dict) and isinstance(data.get(k), dict):
                data[k].update(v)
            else:
                data[k] = v
        return Settings.load(None, **data)

    def cleanup(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as c:
            c.execute(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=%s AND active_pid IS NOT NULL",
                (self.slot,),
            )
            for _ in range(20):
                try:
                    c.execute(
                        "SELECT pg_drop_replication_slot(%s) WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name=%s)",
                        (self.slot, self.slot),
                    )
                    break
                except psycopg.Error:
                    time.sleep(0.1)
            c.execute(f'DROP PUBLICATION IF EXISTS "{self.pub}"')
            for t in self.tables:
                c.execute(f"DROP TABLE IF EXISTS {t} CASCADE")
        r = redis.Redis.from_url(self.redis_url)
        for pattern in (f"walflow:{self.pipeline}:*", f"*{self.suffix}*"):
            for key in r.scan_iter(pattern):
                r.delete(key)


@pytest.fixture
def env() -> Iterator[Env]:
    e = Env(PG_DSN, REDIS_URL, uuid.uuid4().hex[:8])
    try:
        yield e
    finally:
        if PG_AVAILABLE:
            e.cleanup()


async def wait_until(
    predicate: Callable[[], Any], timeout: float = 15.0, interval: float = 0.05, what: str = "condition"
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for: {what}")


@contextlib.asynccontextmanager
async def running(engine: Engine, timeout: float = 20.0) -> AsyncIterator[Engine]:
    await engine.start()
    try:
        await engine.wait_ready(timeout)
        yield engine
    finally:
        await engine.stop()


def reconstruct(events: list[Event]) -> dict[tuple[Any, ...], dict[str, Any]]:
    """Fold an ordered event stream into table state (what a downstream replica would hold)."""
    state: dict[tuple[Any, ...], dict[str, Any]] = {}
    for e in events:
        k = tuple(sorted(e.key.items()))
        if e.op == "d":
            state.pop(k, None)
        elif e.op == "t":
            state = {kk: v for kk, v in state.items() if False}
        else:
            assert e.after is not None
            state[k] = {**state.get(k, {}), **e.after}
    return state
