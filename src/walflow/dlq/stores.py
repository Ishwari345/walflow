"""Dead-letter queue: where events go when delivery has definitively failed.

Nothing is ever silently dropped: an event is either acknowledged by its sink or parked
here with the error, the attempt count and the full envelope, so it can be inspected and
replayed (``POST /dlq/replay``) once the cause is fixed.
"""

from __future__ import annotations

import itertools
import time

import redis.asyncio as aioredis

from walflow.config import Settings
from walflow.core.events import Event
from walflow.core.interfaces import DeadLetter, DeadLetterStore


def _text(v: object) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


class MemoryDeadLetterStore(DeadLetterStore):
    def __init__(self) -> None:
        self._items: dict[str, DeadLetter] = {}
        self._ids = itertools.count(1)

    async def add(self, sink: str, event: Event, error: str, attempts: int) -> None:
        eid = str(next(self._ids))
        self._items[eid] = DeadLetter(eid, sink, error, attempts, time.time(), event)

    async def list_items(self, limit: int = 100) -> list[DeadLetter]:
        return list(self._items.values())[:limit]

    async def count(self) -> int:
        return len(self._items)

    async def remove(self, entry_ids: list[str]) -> int:
        return sum(1 for i in entry_ids if self._items.pop(i, None) is not None)


class RedisDeadLetterStore(DeadLetterStore):
    def __init__(
        self, url: str, key: str, max_len: int = 100_000, client: aioredis.Redis | None = None
    ) -> None:
        self.key = key
        self.max_len = max_len
        self._redis: aioredis.Redis = client or aioredis.from_url(url)

    async def add(self, sink: str, event: Event, error: str, attempts: int) -> None:
        await self._redis.xadd(
            self.key,
            {
                "sink": sink,
                "error": error[:2000],
                "attempts": attempts,
                "failed_at": time.time(),
                "event": event.to_json(),
            },
            maxlen=self.max_len,
            approximate=True,
        )

    async def list_items(self, limit: int = 100) -> list[DeadLetter]:
        rows = await self._redis.xrange(self.key, count=limit) or []
        out: list[DeadLetter] = []
        for entry_id, fields in rows:
            f = {_text(k): _text(v) for k, v in (fields or {}).items()}
            out.append(
                DeadLetter(
                    entry_id=_text(entry_id),
                    sink=f["sink"],
                    error=f["error"],
                    attempts=int(f["attempts"]),
                    failed_at=float(f["failed_at"]),
                    event=Event.from_json(f["event"]),
                )
            )
        return out

    async def count(self) -> int:
        return int(await self._redis.xlen(self.key))

    async def remove(self, entry_ids: list[str]) -> int:
        if not entry_ids:
            return 0
        return int(await self._redis.xdel(self.key, *entry_ids))

    async def close(self) -> None:
        await self._redis.aclose()


def build_dlq(settings: Settings) -> DeadLetterStore:
    if settings.dlq.type == "memory":
        return MemoryDeadLetterStore()
    return RedisDeadLetterStore(settings.dlq_url, f"walflow:{settings.pipeline}:dlq", settings.dlq.max_len)
