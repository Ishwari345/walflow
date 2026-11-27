import asyncio

from walflow.config import RetrySettings
from walflow.core.errors import PermanentSinkError, RetryableSinkError
from walflow.core.events import Event
from walflow.dlq.stores import MemoryDeadLetterStore
from walflow.observability.metrics import Metrics
from walflow.pipeline.ack_tracker import AckTracker
from walflow.pipeline.dispatcher import SinkPipeline, partition_index
from walflow.sinks.memory import MemorySink


def ev(key: int, seq: int = 0, table: str = "orders", lsn: int = 1) -> Event:
    return Event("c", "public", table, {"id": key}, None, {"id": key, "n": seq}, lsn, seq)


def make(sink=None, *, partitions=4, retry=None, tables=("*",)):
    sink = sink or MemorySink("m")
    tracker = AckTracker()
    dlq = MemoryDeadLetterStore()
    retry = retry or RetrySettings(
        max_attempts=3, base_delay=0.001, max_delay=0.005, circuit_failure_threshold=100
    )
    p = SinkPipeline(
        name="m", sink=sink, tables=list(tables), partitions=partitions, queue_size=100,
        retry=retry, tracker=tracker, dlq=dlq, metrics=Metrics(),
    )  # fmt: skip
    return p, sink, tracker, dlq


async def push(p: SinkPipeline, tracker: AckTracker, events: list[Event]):
    tx = tracker.begin()
    for e in events:
        tracker.add(tx)
        await p.submit(e, tx)
    tracker.commit(tx, 999)
    return tx


async def settle(tracker: AckTracker, timeout=5.0):
    async with asyncio.timeout(timeout):
        while tracker.pending_total:
            await asyncio.sleep(0.005)


def test_partitioning_is_stable_and_key_scoped():
    assert partition_index(ev(1), 8) == partition_index(ev(1, seq=99, lsn=5), 8)  # same key -> same partition
    assert {partition_index(ev(k), 8) for k in range(200)} == set(range(8))  # and it spreads


async def test_per_key_order_is_preserved_under_parallelism():
    p, sink, tracker, _ = make(partitions=8)
    await p.start()
    events = [ev(k, seq=s) for s in range(30) for k in range(10)]  # interleaved keys, rising seq per key
    await push(p, tracker, events)
    await settle(tracker)
    await p.stop()
    for k in range(10):
        seqs = [e.after["n"] for e in sink.events if e.key == {"id": k}]
        assert seqs == sorted(seqs) == list(range(30))
    assert tracker.safe_lsn == 999


async def test_retryable_errors_are_retried_then_succeed():
    sink = MemorySink("m")
    sink.fail_next = [RetryableSinkError("boom"), RetryableSinkError("boom")]
    p, _, tracker, dlq = make(sink, partitions=1)
    await p.start()
    await push(p, tracker, [ev(1)])
    await settle(tracker)
    await p.stop()
    assert len(sink.events) == 1 and await dlq.count() == 0 and sink.calls == 3


async def test_exhausted_retries_go_to_dlq_under_dlq_policy():
    sink = MemorySink("m")
    sink.fail_next = [RetryableSinkError("down")] * 10
    p, _, tracker, dlq = make(sink, partitions=1)  # max_attempts=3
    await p.start()
    await push(p, tracker, [ev(1)])
    await settle(tracker)
    await p.stop()
    (entry,) = await dlq.list_items()
    assert entry.attempts == 3 and "retries exhausted" in entry.error and entry.event.key == {"id": 1}
    assert tracker.safe_lsn == 999  # parked safely => the LSN may advance (nothing is lost)


async def test_block_policy_never_dead_letters_and_waits_for_recovery():
    sink = MemorySink("m")
    sink.fail_next = [RetryableSinkError("down")] * 8  # far more than max_attempts
    retry = RetrySettings(
        max_attempts=2,
        base_delay=0.001,
        max_delay=0.003,
        failure_policy="block",
        circuit_failure_threshold=100,
    )
    p, _, tracker, dlq = make(sink, partitions=1, retry=retry)
    await p.start()
    await push(p, tracker, [ev(1)])
    await settle(tracker)
    await p.stop()
    assert len(sink.events) == 1 and await dlq.count() == 0 and sink.calls == 9


async def test_poison_event_is_isolated_from_its_batch():
    class Picky(MemorySink):
        async def send_batch(self, events):
            if any(e.key == {"id": 3} for e in events):
                raise PermanentSinkError("rejected")
            await super().send_batch(events)

    sink = Picky("m")
    p, _, tracker, dlq = make(sink, partitions=1)
    await p.start()
    await push(p, tracker, [ev(i) for i in range(1, 6)])  # all land in one batch (single partition)
    await settle(tracker)
    await p.stop()
    assert sorted(e.key["id"] for e in sink.events) == [1, 2, 4, 5]  # good events were NOT lost
    (entry,) = await dlq.list_items()
    assert entry.event.key == {"id": 3} and entry.error.startswith("permanent")


async def test_circuit_breaker_opens_and_recovers():
    sink = MemorySink("m")
    sink.fail_next = [RetryableSinkError("x")] * 3
    retry = RetrySettings(
        max_attempts=50,
        base_delay=0.001,
        max_delay=0.002,
        circuit_failure_threshold=3,
        circuit_reset_timeout=0.05,
    )
    p, _, tracker, _ = make(sink, partitions=1, retry=retry)
    await p.start()
    await push(p, tracker, [ev(1)])
    await asyncio.sleep(0.02)
    assert p.breaker.state == "open"
    await settle(tracker)
    await p.stop()
    assert p.breaker.state == "closed" and len(sink.events) == 1


async def test_backpressure_blocks_submit_when_queue_is_full():
    sink = MemorySink("m", delay=0.2)
    tracker, dlq = AckTracker(), MemoryDeadLetterStore()
    p = SinkPipeline(
        name="m", sink=sink, tables=["*"], partitions=1, queue_size=2, retry=RetrySettings(),
        tracker=tracker, dlq=dlq, metrics=Metrics(),
    )  # fmt: skip
    await p.start()
    tx = tracker.begin()

    async def producer():
        for i in range(20):
            tracker.add(tx)
            await p.submit(ev(i), tx)

    task = asyncio.create_task(producer())
    await asyncio.sleep(0.05)
    assert not task.done(), "producer must be throttled by the bounded queue"
    assert p.queue_depth() <= 2
    task.cancel()
    await p.stop()


async def test_routing_by_table_pattern():
    p, *_ = make(tables=("public.orders", "audit.*"))
    assert p.accepts(ev(1, table="orders"))
    assert not p.accepts(ev(1, table="users"))
    e = Event("c", "audit", "log", {}, None, {}, 1, 0)
    assert p.accepts(e)
