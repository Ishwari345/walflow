"""Per-sink delivery pipeline: partitioned queues + ordered workers.

Ordering model
--------------
Events are routed to one of N partitions by ``crc32(table + primary key) % N``. Each
partition is a bounded FIFO queue drained by exactly ONE worker, so for any given row
(key) deliveries happen strictly in commit order, while different keys proceed in parallel.
This is the same trade-off Kafka makes: ordering per key, parallelism across keys.

Backpressure
------------
Queues are bounded. When a sink is slow, ``submit`` blocks, which blocks the ingest loop,
which stops draining the replication socket. Postgres then simply keeps the unacknowledged
WAL on disk. Memory use stays flat no matter how slow the sink is.

Failure handling (per delivery)
-------------------------------
* RetryableSinkError -> exponential backoff + jitter; a circuit breaker pauses all workers
  of this sink while it is clearly down.
* PermanentSinkError -> the event is poison: dead-letter it (after isolating it from the
  rest of its batch) and carry on.
* Retries exhausted -> ``failure_policy: dlq`` parks the batch in the DLQ and moves on;
  ``failure_policy: block`` keeps retrying forever (strict ordering, may stall).
"""

from __future__ import annotations

import asyncio
import time
import zlib
from dataclasses import dataclass

import orjson
import structlog

from walflow.config import RetrySettings
from walflow.core.errors import PermanentSinkError, RetryableSinkError
from walflow.core.events import Event
from walflow.core.interfaces import DeadLetterStore, Sink
from walflow.observability.metrics import Metrics
from walflow.pipeline.ack_tracker import AckTracker, Tx
from walflow.pipeline.resilience import CircuitBreaker, RetryPolicy
from walflow.pipeline.transformers import matches

log = structlog.get_logger(__name__)


def partition_index(event: Event, partitions: int) -> int:
    """Stable partition for an event: same table + same key => same partition, always."""
    material = event.full_table.encode() + b"|" + orjson.dumps(event.key, option=orjson.OPT_SORT_KEYS)
    return zlib.crc32(material) % partitions


@dataclass(slots=True)
class _Item:
    event: Event
    token: Tx


class _RetriesExhausted(Exception):
    def __init__(self, cause: BaseException, attempts: int) -> None:
        super().__init__(str(cause))
        self.cause = cause
        self.attempts = attempts


class SinkPipeline:
    def __init__(
        self,
        *,
        name: str,
        sink: Sink,
        tables: list[str],
        partitions: int,
        queue_size: int,
        retry: RetrySettings,
        tracker: AckTracker,
        dlq: DeadLetterStore,
        metrics: Metrics,
    ) -> None:
        self.name = name
        self.sink = sink
        self.tables = tables
        self.retry = retry
        self.tracker = tracker
        self.dlq = dlq
        self.metrics = metrics
        self._policy = RetryPolicy(retry.base_delay, retry.max_delay)
        self.breaker = CircuitBreaker(retry.circuit_failure_threshold, retry.circuit_reset_timeout)
        self._queues: list[asyncio.Queue[_Item]] = [asyncio.Queue(queue_size) for _ in range(partitions)]
        self._workers: list[asyncio.Task[None]] = []

    # -- routing -------------------------------------------------------------------
    def accepts(self, event: Event) -> bool:
        return matches(self.tables, event.full_table)

    async def submit(self, event: Event, token: Tx) -> None:
        """Enqueue for delivery. Blocks when the partition queue is full (backpressure)."""
        await self._queues[partition_index(event, len(self._queues))].put(_Item(event, token))

    def queue_depth(self) -> int:
        return sum(q.qsize() for q in self._queues)

    # -- lifecycle -------------------------------------------------------------------
    async def start(self) -> None:
        await self.sink.start()
        self._workers = [
            asyncio.create_task(self._worker(q), name=f"sink-{self.name}-p{i}")
            for i, q in enumerate(self._queues)
        ]

    async def stop(self) -> None:
        """Cancel workers (call after draining) and close the sink."""
        for w in self._workers:
            w.cancel()
        await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers = []
        await self.sink.close()

    def failed_workers(self) -> list[BaseException]:
        return [
            exc
            for w in self._workers
            if w.done() and not w.cancelled() and (exc := w.exception()) is not None
        ]

    # -- delivery ----------------------------------------------------------------------
    async def _worker(self, queue: asyncio.Queue[_Item]) -> None:
        limit = max(1, self.sink.max_batch_size)
        while True:
            batch = [await queue.get()]
            while len(batch) < limit:
                try:
                    batch.append(queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            await self._process([i.event for i in batch])
            # Every event is now either delivered or safely in the DLQ -> release it.
            for item in batch:
                self.tracker.ack(item.token)

    async def _process(self, events: list[Event]) -> None:
        try:
            await self._send(events)
        except PermanentSinkError as exc:
            if len(events) > 1:
                # Isolate the poison message(s): redeliver one by one so good events still land.
                for e in events:
                    await self._process([e])
                return
            await self._dead_letter(events[0], f"permanent: {exc}", 1)
            return
        except _RetriesExhausted as exc:
            for e in events:
                await self._dead_letter(e, f"retries exhausted: {exc.cause}", exc.attempts)
            return
        self._record_delivered(events)

    async def _send(self, events: list[Event]) -> None:
        attempt = 0
        while True:
            await self.breaker.wait_until_allowed()
            error: BaseException
            retry_after: float | None = None
            try:
                await self.sink.send_batch(events)
            except PermanentSinkError:
                self.breaker.record_success()  # the sink answered; the *event* is the problem
                self.metrics.delivery_failures.labels(self.name, "permanent").inc()
                raise
            except asyncio.CancelledError:
                raise
            except RetryableSinkError as exc:
                error, retry_after = exc, exc.retry_after
            except Exception as exc:  # unexpected sink bug: treat as transient, but log loudly
                log.exception("sink_unexpected_error", sink=self.name)
                error = exc
            else:
                self.breaker.record_success()
                return

            self.breaker.record_failure()
            self.metrics.delivery_failures.labels(self.name, "retryable").inc()
            attempt += 1
            if self.retry.failure_policy == "dlq" and attempt >= self.retry.max_attempts:
                raise _RetriesExhausted(error, attempt)
            self.metrics.retries.labels(self.name).inc()
            delay = retry_after if retry_after is not None else self._policy.delay(attempt)
            log.warning(
                "sink_retry", sink=self.name, attempt=attempt, delay=round(delay, 3), error=str(error),
                circuit=self.breaker.state,
            )  # fmt: skip
            await asyncio.sleep(delay)

    async def _dead_letter(self, event: Event, error: str, attempts: int) -> None:
        backoff = 0.5
        while True:
            try:
                await self.dlq.add(self.name, event, error, attempts)
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Never drop an event because the DLQ itself hiccuped: keep trying.
                log.error("dlq_write_failed", sink=self.name, error=str(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)
        self.metrics.dead_lettered.labels(self.name).inc()
        log.error(
            "event_dead_lettered", sink=self.name, event_id=event.id, table=event.full_table, error=error
        )

    def _record_delivered(self, events: list[Event]) -> None:
        m = self.metrics
        n = len(events)
        m.events_delivered.labels(self.name).inc(n)
        m.batch_size.labels(self.name).observe(n)
        now_mono, now_wall = time.monotonic(), time.time()
        for e in events:
            m.pipeline_latency.labels(self.name).observe(max(0.0, now_mono - e.received_mono))
            if e.commit_ts is not None:
                m.e2e_latency.labels(self.name).observe(max(0.0, now_wall - e.commit_ts.timestamp()))
