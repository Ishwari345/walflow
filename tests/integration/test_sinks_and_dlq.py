import httpx
import pytest
import redis.asyncio as aioredis

from tests.conftest import running, wait_until
from walflow.checkpoint.stores import MemoryCheckpointStore, RedisCheckpointStore
from walflow.core.events import Event
from walflow.core.interfaces import CheckpointState
from walflow.dlq.stores import MemoryDeadLetterStore, RedisDeadLetterStore
from walflow.pipeline.engine import Engine
from walflow.sinks.redis_stream import RedisStreamSink
from walflow.sinks.webhook import WebhookSink

pytestmark = pytest.mark.integration


def ev(i, lsn=1000, seq=0, table="orders"):
    return Event("c", "public", table, {"id": i}, None, {"id": i}, lsn, seq)


async def test_redis_sink_writes_per_table_streams_and_dedupes_redelivery(env):
    r = aioredis.from_url(env.redis_url)
    sink = RedisStreamSink(f"s{env.suffix}", env.redis_url, prefix=f"wf{env.suffix}", dedupe_ttl=60)
    batch = [ev(1), ev(2, seq=1), ev(3, table="users", seq=2)]
    await sink.send_batch(batch)
    await sink.send_batch(batch)  # the crash-recovery scenario: the same events arrive again
    assert await r.xlen(f"wf{env.suffix}.public.orders") == 2, "duplicates must not be written twice"
    assert await r.xlen(f"wf{env.suffix}.public.users") == 1
    entries = await r.xrange(f"wf{env.suffix}.public.orders")
    assert [e[1][b"id"].decode() for e in entries] == [ev(1).id, ev(2, seq=1).id]
    assert Event.from_json(entries[0][1][b"data"]).key == {"id": 1}
    await sink.close()
    await r.aclose()


async def test_redis_sink_out_of_order_arrival_never_drops_a_new_event(env):
    """Regression guard for the design decision: partitions deliver in parallel, so an *older*
    LSN can arrive after a newer one. That must be written, not mistaken for a duplicate."""
    r = aioredis.from_url(env.redis_url)
    sink = RedisStreamSink(f"s{env.suffix}", env.redis_url, prefix=f"wf{env.suffix}")
    await sink.send_batch([ev(1, lsn=2000)])
    await sink.send_batch([ev(2, lsn=1000)])  # older LSN arrives second
    assert await r.xlen(f"wf{env.suffix}.public.orders") == 2
    await sink.close()
    await r.aclose()


async def test_redis_sink_maxlen_trims(env):
    r = aioredis.from_url(env.redis_url)
    sink = RedisStreamSink(f"s{env.suffix}", env.redis_url, prefix=f"wf{env.suffix}", maxlen=10, dedupe_ttl=0)
    await sink.send_batch([ev(i, seq=i) for i in range(200)])
    assert 10 <= await r.xlen(f"wf{env.suffix}.public.orders") < 200
    await sink.close()
    await r.aclose()


async def test_redis_checkpoint_and_dlq_stores(env):
    store = RedisCheckpointStore(env.redis_url, f"walflow:{env.pipeline}:checkpoint")
    await store.save(CheckpointState("streaming", 42, "s", {"public.t": {"version": 3}}))
    again = await RedisCheckpointStore(env.redis_url, f"walflow:{env.pipeline}:checkpoint").load()
    assert (again.phase, again.confirmed_lsn, again.schemas["public.t"]["version"]) == ("streaming", 42, 3)
    await store.close()

    dlq = RedisDeadLetterStore(env.redis_url, f"walflow:{env.pipeline}:dlq")
    await dlq.add("webhook", ev(5), "HTTP 400", 1)
    (item,) = await dlq.list_items()
    assert (item.sink, item.error, item.attempts, item.event.id) == ("webhook", "HTTP 400", 1, ev(5).id)
    assert await dlq.count() == 1 and await dlq.remove([item.entry_id]) == 1 and await dlq.count() == 0
    await dlq.close()


async def test_end_to_end_redis_stream_sink_through_engine(env):
    t = env.create_items_table()
    prefix = f"wf{env.suffix}"
    settings = env.settings(
        [t],
        sinks=[{"name": "rs", "type": "redis_stream", "options": {"url": env.redis_url, "prefix": prefix}}],
    )
    engine = Engine(settings, checkpoint=MemoryCheckpointStore(), dlq=MemoryDeadLetterStore())
    r = aioredis.from_url(env.redis_url)
    async with running(engine):
        for i in range(1, 21):
            env.sql(f"INSERT INTO {t} VALUES ({i}, 'n', {i})")
        await wait_until(lambda: r.xlen(f"{prefix}.public.{t}"), what="stream exists")
        await wait_until(lambda: _len_is(r, f"{prefix}.public.{t}", 20), what="20 entries")
    await r.aclose()


async def _len_is(r, key, n):
    return await r.xlen(key) == n


async def test_poison_event_goes_to_dlq_and_can_be_replayed_after_fix(env):
    t = env.create_items_table()
    delivered: list[bytes] = []
    reject_id3 = {"on": True}

    def handler(req: httpx.Request) -> httpx.Response:
        body = req.content
        if reject_id3["on"] and b'"id":3' in body.replace(b" ", b"")[:200] + body.replace(b" ", b""):
            return httpx.Response(422)  # receiver rejects this one event
        delivered.append(body)
        return httpx.Response(200)

    sink = WebhookSink("hook", "http://hook.test/x", transport=httpx.MockTransport(handler))
    settings = env.settings(
        [t], sinks=[{"name": "hook", "type": "webhook", "options": {"url": "http://hook.test/x"}}]
    )
    dlq = MemoryDeadLetterStore()
    engine = Engine(settings, sinks={"hook": sink}, checkpoint=MemoryCheckpointStore(), dlq=dlq)
    async with running(engine):
        for i in range(1, 6):
            env.sql(f"INSERT INTO {t} VALUES ({i}, 'n', {i})")
        await wait_until(lambda: len(delivered) == 4, what="4 good deliveries")
        await wait_until(lambda: dlq._items, what="1 dead letter")
        (entry,) = await dlq.list_items()
        assert entry.event.key == {"id": 3} and "422" in entry.error
        # The poison event did not block the pipeline, and its LSN was still acknowledged.
        await wait_until(lambda: engine.status()["in_flight_events"] == 0)
        reject_id3["on"] = False  # "deploy the fix"
        result = await engine.replay_dlq()
        assert result == {"replayed": 1, "failed": 0}
        assert await dlq.count() == 0 and len(delivered) == 5
