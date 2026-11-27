"""Checkpoint stores: where walflow remembers its own state between runs.

Important: the *replication slot* inside Postgres is the authority for "where do I resume
from". The checkpoint store records what Postgres cannot: whether the initial snapshot
finished (so a restart does not redo it, and a half-finished one is detected), schema
versions, and the last LSN we acknowledged (so we can detect a lost slot).

We deliberately do NOT store this in the source database: every write there would itself
generate WAL that flows back through the publication.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
from dataclasses import asdict
from pathlib import Path
from typing import Any

import orjson
import redis.asyncio as aioredis

from walflow.config import CheckpointSettings
from walflow.core.interfaces import CheckpointState, CheckpointStore


def _to_bytes(state: CheckpointState) -> bytes:
    return orjson.dumps(asdict(state))


def _from_bytes(raw: bytes | str | None) -> CheckpointState:
    if not raw:
        return CheckpointState()
    data: dict[str, Any] = orjson.loads(raw)
    return CheckpointState(
        phase=data.get("phase", "new"),
        confirmed_lsn=int(data.get("confirmed_lsn", 0)),
        slot=data.get("slot"),
        schemas=data.get("schemas", {}),
    )


class MemoryCheckpointStore(CheckpointStore):
    def __init__(self) -> None:
        self._raw: bytes | None = None

    async def load(self) -> CheckpointState:
        return _from_bytes(self._raw)

    async def save(self, state: CheckpointState) -> None:
        self._raw = _to_bytes(state)


class FileCheckpointStore(CheckpointStore):
    """JSON file written atomically (write temp file, fsync, rename)."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)

    async def load(self) -> CheckpointState:
        def read() -> bytes | None:
            return self.path.read_bytes() if self.path.exists() else None

        return _from_bytes(await asyncio.to_thread(read))

    async def save(self, state: CheckpointState) -> None:
        raw = _to_bytes(state)

        def write() -> None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".ckpt-")
            try:
                with os.fdopen(fd, "wb") as fh:
                    fh.write(raw)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, self.path)  # atomic on POSIX: readers never see a partial file
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise

        await asyncio.to_thread(write)


class RedisCheckpointStore(CheckpointStore):
    def __init__(self, url: str, key: str, client: aioredis.Redis | None = None) -> None:
        self.key = key
        self._redis: aioredis.Redis = client or aioredis.from_url(url)

    async def load(self) -> CheckpointState:
        return _from_bytes(await self._redis.get(self.key))

    async def save(self, state: CheckpointState) -> None:
        await self._redis.set(self.key, _to_bytes(state))

    async def close(self) -> None:
        await self._redis.aclose()


def build_checkpoint_store(settings: CheckpointSettings, pipeline: str) -> CheckpointStore:
    if settings.type == "memory":
        return MemoryCheckpointStore()
    if settings.type == "file":
        return FileCheckpointStore(settings.path)
    return RedisCheckpointStore(settings.url, f"walflow:{pipeline}:checkpoint")
