"""Replication reader: the bridge between psycopg2's blocking stream and asyncio.

psycopg2 is the mature Python driver for the *replication protocol* (``START_REPLICATION``,
``read_message``, status updates), but its API is blocking. So the stream is read in one
dedicated thread, and messages cross into the event loop in batches through a bounded
``asyncio.Queue``.

Backpressure falls out of that design: when the engine is slow the queue fills, the reader
thread blocks in ``put`` and stops calling ``read_message``, the TCP receive buffer fills,
and Postgres' walsender stops sending. While blocked, the thread still sends periodic
status updates, otherwise the server would assume we died and drop the connection
(``wal_sender_timeout``).

Acknowledgement: every ``feedback_interval`` the thread tells Postgres "I have durably
processed everything up to LSN X", where X comes from the ack tracker (``get_confirmed``).
"""

from __future__ import annotations

import asyncio
import contextlib
import select
import threading
import time
from collections.abc import AsyncIterator, Callable
from typing import Any, NamedTuple

import psycopg2
import psycopg2.extras
import structlog

from walflow.core.errors import SourceError
from walflow.source.admin import SESSION_OPTIONS

log = structlog.get_logger(__name__)


class RawMessage(NamedTuple):
    data_start: int
    wal_end: int
    payload: bytes


class _Failure:
    def __init__(self, exc: BaseException) -> None:
        self.exc = exc


_CLOSED = object()


class _Stop(Exception):
    pass


class ReplicationReader:
    def __init__(
        self,
        *,
        dsn: str,
        slot: str,
        publication: str,
        get_confirmed: Callable[[], int],
        start_lsn: int = 0,
        batch_size: int = 256,
        queue_batches: int = 8,
        feedback_interval: float = 1.0,
    ) -> None:
        self._dsn = dsn
        self._slot = slot
        self._publication = publication
        self._get_confirmed = get_confirmed
        self._start_lsn = start_lsn
        self._batch_size = batch_size
        self._queue_batches = queue_batches
        self._feedback_interval = feedback_interval

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._q: asyncio.Queue[Any] = asyncio.Queue(queue_batches)
        self._last_fb_lsn = 0
        self._last_fb_time = 0.0

        self.connected = False
        #: Server WAL end observed while idle (keepalives). Safe to acknowledge when nothing is in flight.
        self.idle_lsn = 0
        self.messages_read = 0

    # -- async side ------------------------------------------------------------------------
    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._thread = threading.Thread(target=self._run, name="walflow-reader", daemon=True)
        self._thread.start()

    async def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            await asyncio.to_thread(self._thread.join, 10)

    def queue_idle(self) -> bool:
        return self._q.empty()

    async def batches(self) -> AsyncIterator[list[RawMessage]]:
        while True:
            item = await self._q.get()
            if isinstance(item, _Failure):
                raise SourceError(f"replication stream failed: {item.exc}") from item.exc
            if item is _CLOSED:
                return
            yield item

    # -- thread side --------------------------------------------------------------------------
    def _run(self) -> None:
        conn = None
        cur = None
        try:
            conn = psycopg2.connect(
                self._dsn,
                connection_factory=psycopg2.extras.LogicalReplicationConnection,
                options=SESSION_OPTIONS,
            )
            cur = conn.cursor()
            cur.start_replication(
                slot_name=self._slot,
                decode=False,
                start_lsn=self._start_lsn,
                options={"proto_version": "1", "publication_names": self._publication},
            )
            self.connected = True
            log.info("replication_started", slot=self._slot, publication=self._publication)
            self._pump(conn, cur)
        except _Stop:
            pass
        except BaseException as exc:
            self._post(_Failure(exc))
        finally:
            self.connected = False
            if cur is not None:
                try:  # last acknowledgement so a clean shutdown loses no progress
                    self._last_fb_time = 0.0
                    self._feedback(cur)
                except Exception:
                    pass
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
            self._post(_CLOSED, best_effort=True)

    def _pump(self, conn: Any, cur: Any) -> None:
        batch: list[RawMessage] = []
        while not self._stop.is_set():
            msg = cur.read_message()
            if msg is not None:
                batch.append(RawMessage(msg.data_start, msg.wal_end, msg.payload))
                self.messages_read += 1
                if len(batch) >= self._batch_size:
                    self._handoff(batch, cur)
                    batch = []
                continue
            if batch:  # socket drained: ship what we have promptly (low latency when idle)
                self._handoff(batch, cur)
                batch = []
                continue
            if cur.wal_end > self.idle_lsn:
                self.idle_lsn = cur.wal_end
            self._feedback(cur)
            select.select([conn], [], [], 0.2)

    def _feedback(self, cur: Any) -> None:
        confirmed = self._get_confirmed()
        now = time.monotonic()
        if confirmed and (
            confirmed != self._last_fb_lsn or now - self._last_fb_time >= self._feedback_interval
        ):
            cur.send_feedback(write_lsn=confirmed, flush_lsn=confirmed, apply_lsn=confirmed, force=True)
            self._last_fb_lsn, self._last_fb_time = confirmed, now

    def _handoff(self, batch: list[RawMessage], cur: Any) -> None:
        assert self._loop is not None
        fut = asyncio.run_coroutine_threadsafe(self._q.put(batch), self._loop)
        while True:
            try:
                fut.result(timeout=0.5)
                return
            except TimeoutError:
                if self._stop.is_set():
                    fut.cancel()
                    raise _Stop from None
                self._feedback(cur)  # stay alive to the server while the engine is busy

    def _post(self, item: object, *, best_effort: bool = False) -> None:
        if self._loop is None or self._loop.is_closed():
            return
        try:
            fut = asyncio.run_coroutine_threadsafe(self._q.put(item), self._loop)
            fut.result(timeout=2 if best_effort else 30)
        except Exception:
            pass
