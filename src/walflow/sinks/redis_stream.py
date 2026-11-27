"""Redis Streams sink.

One stream per table (``<prefix>.<schema>.<table>``) so consumers can read just the tables
they care about, with consumer groups for horizontal scaling.

Each entry has fields: ``id`` (the event id), ``op``, ``key`` (JSON) and ``data`` (full
envelope JSON).

Idempotent producer
-------------------
After a crash, Postgres replays everything since the last acknowledged LSN, so some events
are delivered twice. To make the *effect* exactly-once, each XADD is wrapped in a Lua script
that first does ``SET dedupe:<event id> NX EX <ttl>``: if the key already existed the event
was already written and the script does nothing. Redis runs the script atomically, so there
is no window where the marker exists without the entry (or vice versa).

Why not use explicit stream IDs (``XADD stream <lsn>-<seq>``) for dedupe? Partitions deliver
in parallel, so entries for one table can arrive slightly out of LSN order; Redis would
reject an "older" ID and we would silently drop a *new* event. The marker approach has no
ordering assumption. The cost is one short-lived key per event (``dedupe_ttl``; 0 disables).
"""

from __future__ import annotations

from typing import Any

import orjson
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from walflow.core.errors import ConfigError, RetryableSinkError
from walflow.core.events import Event
from walflow.core.interfaces import Sink
from walflow.sinks.registry import register_sink

_XADD_ONCE = """
if tonumber(ARGV[1]) > 0 then
  if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
    return 0
  end
end
local maxlen = tonumber(ARGV[2])
if maxlen > 0 then
  redis.call('XADD', KEYS[2], 'MAXLEN', '~', maxlen, '*', 'id', ARGV[3], 'op', ARGV[4], 'key', ARGV[5], 'data', ARGV[6])
else
  redis.call('XADD', KEYS[2], '*', 'id', ARGV[3], 'op', ARGV[4], 'key', ARGV[5], 'data', ARGV[6])
end
return 1
"""


class RedisStreamSink(Sink):
    max_batch_size = 200

    def __init__(
        self,
        name: str,
        url: str,
        *,
        prefix: str = "walflow",
        maxlen: int = 0,
        dedupe_ttl: int = 600,
        client: aioredis.Redis | None = None,
    ) -> None:
        super().__init__(name)
        self.url = url
        self.prefix = prefix
        self.maxlen = maxlen
        self.dedupe_ttl = dedupe_ttl
        self._redis: aioredis.Redis = client or aioredis.from_url(url)
        self._script = self._redis.register_script(_XADD_ONCE)

    def stream_for(self, event: Event) -> str:
        return f"{self.prefix}.{event.schema}.{event.table}"

    async def send_batch(self, events: list[Event]) -> None:
        try:
            pipe = self._redis.pipeline(transaction=False)
            for e in events:
                await self._script(
                    keys=[f"{self.prefix}:dedupe:{self.name}:{e.id}", self.stream_for(e)],
                    args=[
                        self.dedupe_ttl,
                        self.maxlen,
                        e.id,
                        e.op,
                        orjson.dumps(e.key),
                        e.to_json(),
                    ],
                    client=pipe,
                )
            await pipe.execute()
        except RedisError as exc:
            raise RetryableSinkError(f"redis: {exc}") from exc

    async def close(self) -> None:
        await self._redis.aclose()


@register_sink("redis_stream")
def _redis_stream(name: str, options: dict[str, Any]) -> Sink:
    if "url" not in options:
        raise ConfigError(f"sink {name!r}: option 'url' is required")
    return RedisStreamSink(
        name,
        str(options["url"]),
        prefix=str(options.get("prefix", "walflow")),
        maxlen=int(options.get("maxlen", 0)),
        dedupe_ttl=int(options.get("dedupe_ttl", 600)),
    )
