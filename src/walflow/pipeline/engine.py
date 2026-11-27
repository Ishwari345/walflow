"""The engine: wires source -> decoder -> transformers -> per-sink pipelines -> acks.

Lifecycle of ``run()``::

    setup        preflight, publication, sinks, checkpoint
    prepare      decide: fresh start (create slot [+ snapshot]) | resume | slot lost
    stream       reader thread -> decode -> transform -> fan out -> (workers deliver, ack)
                 reconnects with backoff on failure
    shutdown     stop reading, drain in-flight events, final acknowledgement, close everything

Delivery guarantee: at-least-once. The LSN is acknowledged to Postgres only after every
event up to it has been acknowledged by every sink (or durably parked in the DLQ).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import Any

import structlog

from walflow.checkpoint.stores import build_checkpoint_store
from walflow.config import Settings
from walflow.core.errors import ProtocolError, SlotLostError, SourceError, WalflowError
from walflow.core.events import Event
from walflow.core.interfaces import CheckpointState, CheckpointStore, DeadLetterStore, Sink, Transformer
from walflow.core.lsn import format_lsn
from walflow.dlq.stores import build_dlq
from walflow.observability.metrics import Metrics
from walflow.pipeline.ack_tracker import AckTracker, Tx
from walflow.pipeline.dispatcher import SinkPipeline
from walflow.pipeline.transformers import build_transformers
from walflow.sinks.registry import build_sink
from walflow.source.admin import SourceAdmin
from walflow.source.pgoutput import PgOutputDecoder, TxBegin, TxCommit
from walflow.source.reader import RawMessage, ReplicationReader
from walflow.source.schema import SchemaRegistry
from walflow.source.slots import create_slot
from walflow.source.snapshot import Snapshotter

log = structlog.get_logger(__name__)


class Engine:
    def __init__(
        self,
        settings: Settings,
        *,
        sinks: dict[str, Sink] | None = None,
        checkpoint: CheckpointStore | None = None,
        dlq: DeadLetterStore | None = None,
        metrics: Metrics | None = None,
        resnapshot: bool = False,
    ) -> None:
        self.settings = settings
        self.metrics = metrics or Metrics(settings.pipeline)
        self.admin = SourceAdmin(settings.source.dsn)
        self.checkpoint = checkpoint or build_checkpoint_store(settings.checkpoint, settings.pipeline)
        self.dlq = dlq or build_dlq(settings)
        self._injected_sinks = sinks or {}
        self._resnapshot = resnapshot

        self.tracker = AckTracker()
        self.registry = SchemaRegistry(
            key_overrides={t.name: tuple(t.key_columns) for t in settings.source.tables if t.key_columns},
            on_change=lambda table, _v: self.metrics.schema_changes.labels(table).inc(),
        )
        self.state = CheckpointState()
        self.pipelines: list[SinkPipeline] = []
        self._transformers: list[Transformer] = []
        self._reader: ReplicationReader | None = None

        self._task: asyncio.Task[None] | None = None
        self._run_task: asyncio.Task[Any] | None = None
        self._stream_task: asyncio.Task[None] | None = None
        self._bg: list[asyncio.Task[None]] = []
        self._stopping = asyncio.Event()
        self._gate = asyncio.Event()
        self._gate.set()
        self.ready = asyncio.Event()
        self._tx: Tx | None = None
        self._handling = False
        self._fatal: BaseException | None = None
        self._saved_lsn = -1
        self._started_at = time.monotonic()
        self._phase_label = "starting"
        self._server_lsn = 0
        self._lag_bytes = 0
        self._dlq_size = 0

    # ------------------------------------------------------------------ public API ------
    async def start(self) -> None:
        """Run in the background (tests, embedding). Use ``wait_ready`` to wait for streaming."""
        self._task = asyncio.create_task(self._run(), name="walflow-engine")

    async def run(self) -> None:
        """Run until stopped or fatally failed (used by the CLI)."""
        await self._run()

    async def wait_ready(self, timeout: float = 30.0) -> None:
        waiter = asyncio.create_task(self.ready.wait())
        try:
            tasks: set[asyncio.Task[Any]] = {waiter}
            if self._task:
                tasks.add(self._task)
            async with asyncio.timeout(timeout):
                await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            waiter.cancel()
        if self._task and self._task.done() and not self.ready.is_set():
            exc = self._task.exception()
            raise exc if exc else WalflowError("engine stopped before becoming ready")

    async def stop(self) -> None:
        self._stopping.set()
        # Interrupt whichever phase we are in (streaming, or setup/snapshot before streaming starts).
        target = self._stream_task or self._run_task
        if target is not None and not target.done():
            target.cancel()
        if self._task:
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    def pause(self) -> None:
        self._gate.clear()

    def resume(self) -> None:
        self._gate.set()

    @property
    def paused(self) -> bool:
        return not self._gate.is_set()

    @property
    def confirmed_lsn(self) -> int:
        return self.tracker.safe_lsn

    async def drain(self, timeout: float | None = None) -> bool:
        """Wait until every delivery handed to a sink has been acknowledged."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while self.tracker.pending_total > 0:
            if deadline is not None and time.monotonic() > deadline:
                return False
            await asyncio.sleep(0.01)
        return True

    def status(self) -> dict[str, Any]:
        reader = self._reader
        state = (
            "stopping" if self._stopping.is_set()
            else "paused" if self.paused
            else self._phase_label
        )  # fmt: skip
        return {
            "pipeline": self.settings.pipeline,
            "state": state,
            "connected": bool(reader and reader.connected),
            "confirmed_lsn": format_lsn(self.tracker.safe_lsn),
            "server_lsn": format_lsn(self._server_lsn),
            "replication_lag_bytes": self._lag_bytes,
            "in_flight_events": self.tracker.pending_total,
            "open_transactions": self.tracker.open_transactions,
            "dlq_size": self._dlq_size,
            "uptime_seconds": round(time.monotonic() - self._started_at, 1),
            "sinks": {
                p.name: {"queue_depth": p.queue_depth(), "circuit": p.breaker.state} for p in self.pipelines
            },
        }

    def schemas(self) -> dict[str, dict[str, Any]]:
        return self.registry.snapshot()

    async def replay_dlq(self, ids: list[str] | None = None, limit: int = 1000) -> dict[str, int]:
        """Re-deliver dead-lettered events directly to their sinks; remove those that succeed.

        Replay does not go through the ordered partitions, so per-key ordering relative to live
        traffic is not guaranteed: replay once the root cause is fixed, ideally with traffic paused.
        """
        by_name = {p.name: p for p in self.pipelines}
        ok: list[str] = []
        failed = 0
        for entry in await self.dlq.list_items(limit):
            if ids is not None and entry.entry_id not in ids:
                continue
            pipeline = by_name.get(entry.sink)
            if pipeline is None:
                failed += 1
                continue
            try:
                await pipeline.sink.send_batch([entry.event])
                ok.append(entry.entry_id)
            except Exception as exc:
                log.warning("dlq_replay_failed", sink=entry.sink, event_id=entry.event.id, error=str(exc))
                failed += 1
        removed = await self.dlq.remove(ok)
        return {"replayed": removed, "failed": failed}

    # ------------------------------------------------------------------ main task --------
    async def _run(self) -> None:
        self._run_task = asyncio.current_task()
        try:
            await self._setup()
            await self._prepare_source()
            self._bg = [
                asyncio.create_task(self._housekeeping(), name="walflow-housekeeping"),
                asyncio.create_task(self._checkpoint_loop(), name="walflow-checkpoint"),
                asyncio.create_task(self._monitor_loop(), name="walflow-monitor"),
            ]
            self._phase_label = "running"
            self._stream_task = asyncio.create_task(self._stream_loop(), name="walflow-stream")
            try:
                await self._stream_task
            except asyncio.CancelledError:
                if not self._stopping.is_set() and self._fatal is None:
                    raise
            if self._fatal is not None:
                raise WalflowError(f"engine failed: {self._fatal!r}") from self._fatal
        finally:
            await self._shutdown()

    async def _setup(self) -> None:
        s = self.settings
        self.state = await self.checkpoint.load()
        self.registry = SchemaRegistry(
            self.state.schemas,
            key_overrides={t.name: tuple(t.key_columns) for t in s.source.tables if t.key_columns},
            on_change=lambda table, _v: self.metrics.schema_changes.labels(table).inc(),
        )
        self.tracker = AckTracker(self.state.confirmed_lsn)

        report = await self.admin.preflight(s.source)
        for w in report.warnings:
            log.warning("preflight_warning", detail=w)
        report.raise_if_failed()

        await self.admin.ensure_publication(s.source)
        await self.admin.ensure_replica_identity(await self.admin.resolve_tables(s.source))

        self._transformers = build_transformers(s.transformers)
        for sink_cfg in s.sinks:
            sink = self._injected_sinks.get(sink_cfg.name) or build_sink(sink_cfg)
            self.pipelines.append(
                SinkPipeline(
                    name=sink_cfg.name,
                    sink=sink,
                    tables=sink_cfg.tables,
                    partitions=s.engine.partitions,
                    queue_size=s.engine.partition_queue_size,
                    retry=sink_cfg.retry,
                    tracker=self.tracker,
                    dlq=self.dlq,
                    metrics=self.metrics,
                )  # fmt: skip
            )
        for p in self.pipelines:
            await p.start()
        log.info("engine_setup_complete", pipeline=s.pipeline, sinks=[p.name for p in self.pipelines])

    async def _prepare_source(self) -> None:
        """Decide between: fresh start, resume, interrupted snapshot, lost slot."""
        src = self.settings.source
        slot = await self.admin.get_slot(src.slot)
        st = self.state

        if self._resnapshot:
            log.warning("resnapshot_requested", slot=src.slot)
            if slot is not None:
                await self.admin.drop_slot(src.slot)
                slot = None
            self.state = st = CheckpointState()

        if slot is None:
            if st.phase == "streaming" and st.confirmed_lsn > 0:
                raise SlotLostError(
                    f"replication slot {src.slot!r} no longer exists but a checkpoint at "
                    f"{format_lsn(st.confirmed_lsn)} does: changes since then may be lost. "
                    "Re-run with --resnapshot to rebuild from a fresh snapshot."
                )
            await self._initial_load()
        elif st.phase == "snapshotting":
            log.warning("interrupted_snapshot_detected_restarting", slot=src.slot)
            await self.admin.drop_slot(src.slot)
            await self._initial_load()
        elif st.phase == "new":
            log.warning("adopting_existing_slot_without_checkpoint", slot=src.slot)
            st.phase, st.slot = "streaming", src.slot
            await self.checkpoint.save(st)
        else:
            log.info(
                "resuming", slot=src.slot,
                confirmed_flush_lsn=format_lsn(slot.confirmed_flush_lsn or 0),
                checkpoint_lsn=format_lsn(st.confirmed_lsn),
            )  # fmt: skip

    async def _initial_load(self) -> None:
        src = self.settings.source
        st = self.state
        want_snapshot = src.snapshot == "initial"
        # Persist intent BEFORE creating the slot: a crash in between is then detected on restart.
        st.phase, st.slot = ("snapshotting" if want_snapshot else "streaming"), src.slot
        await self.checkpoint.save(st)

        creation = await create_slot(src.dsn, src.slot, export_snapshot=want_snapshot)
        log.info("slot_created", slot=src.slot, consistent_point=format_lsn(creation.consistent_point))
        try:
            if want_snapshot:
                assert creation.snapshot_name is not None
                self._phase_label = "snapshotting"
                tables = await self.admin.resolve_tables(src)
                snap = Snapshotter(self.admin, tables, self.registry, src.snapshot_batch_size)
                tx = self.tracker.begin()

                async def emit(event: Event) -> None:
                    self.metrics.snapshot_rows.inc()
                    await self._dispatch(event, tx)

                started = time.monotonic()
                rows = await snap.run(creation.snapshot_name, creation.consistent_point, emit)
                self.tracker.commit(tx, creation.consistent_point)
                await self.drain()
                log.info("snapshot_complete", rows=rows, seconds=round(time.monotonic() - started, 2))
        finally:
            creation.close()
        st.phase = "streaming"
        st.confirmed_lsn = max(creation.consistent_point, self.tracker.safe_lsn)
        st.schemas = self.registry.snapshot()
        await self.checkpoint.save(st)
        self._saved_lsn = st.confirmed_lsn

    # ------------------------------------------------------------------ streaming --------
    async def _stream_loop(self) -> None:
        cfg = self.settings.engine
        delay = cfg.reconnect_min_delay
        while not self._stopping.is_set():
            reader = ReplicationReader(
                dsn=self.settings.source.dsn,
                slot=self.settings.source.slot,
                publication=self.settings.source.publication,
                get_confirmed=lambda: self.tracker.safe_lsn,
                batch_size=cfg.reader_batch_size,
                queue_batches=cfg.ingest_queue_batches,
                feedback_interval=1.0,
            )
            self._reader = reader
            watcher: asyncio.Task[None] | None = None
            try:
                await reader.start()
                watcher = asyncio.create_task(self._watch_connected(reader))
                decoder = PgOutputDecoder(self.registry)
                async for batch in reader.batches():
                    delay = cfg.reconnect_min_delay  # healthy: reset backoff
                    await self._handle_batch(decoder, batch)
                if self._stopping.is_set():
                    break
            except asyncio.CancelledError:
                raise
            except (SourceError, ProtocolError) as exc:
                log.error("stream_failed_will_reconnect", error=str(exc), retry_in=round(delay, 1))
                self.metrics.session_restarts.inc()
            finally:
                if watcher:
                    watcher.cancel()
                self.metrics.reader_connected.set(0)
                await reader.stop()
            await self._quiesce()
            try:
                async with asyncio.timeout(delay):
                    await self._stopping.wait()
            except TimeoutError:
                pass
            delay = min(delay * 2, cfg.reconnect_max_delay)

    async def _watch_connected(self, reader: ReplicationReader) -> None:
        while not reader.connected:
            await asyncio.sleep(0.02)
        self.metrics.reader_connected.set(1)
        self.ready.set()

    async def _quiesce(self) -> None:
        """Between sessions: let in-flight deliveries finish, forget the half-read transaction."""
        await self.drain(self.settings.engine.drain_timeout)
        dropped = self.tracker.discard_open()
        self._tx = None
        if dropped:
            log.info("discarded_incomplete_transaction", count=dropped)

    async def _handle_batch(self, decoder: PgOutputDecoder, batch: list[RawMessage]) -> None:
        await self._gate.wait()  # pause/resume
        self._handling = True
        try:
            for raw in batch:
                for item in decoder.decode(raw.payload):
                    if isinstance(item, TxBegin):
                        self._tx = self.tracker.begin()
                    elif isinstance(item, TxCommit):
                        if self._tx is not None:
                            self.tracker.commit(self._tx, item.end_lsn)
                            self._tx = None
                    else:
                        self.metrics.events_received.labels(item.op).inc()
                        assert self._tx is not None
                        await self._dispatch(item, self._tx)
        finally:
            self._handling = False

    async def _dispatch(self, event: Event, tx: Tx) -> None:
        for t in self._transformers:
            transformed = t.apply(event)
            if transformed is None:
                return
            event = transformed
        for p in self.pipelines:
            if p.accepts(event):
                self.tracker.add(tx)
                await p.submit(event, tx)  # blocks when the sink is slow: backpressure

    # ------------------------------------------------------------------ background ---------
    async def _housekeeping(self) -> None:
        interval = self.settings.engine.status_interval
        while True:
            await asyncio.sleep(interval)
            m = self.metrics
            m.in_flight.set(self.tracker.pending_total)
            m.confirmed_lsn.set(self.tracker.safe_lsn)
            for p in self.pipelines:
                m.queue_depth.labels(p.name).set(p.queue_depth())
                m.circuit_state.labels(p.name).set(p.breaker.metric_value)
                failed = p.failed_workers()
                if failed:
                    self._fatal = failed[0]
                    log.error("sink_worker_crashed", sink=p.name, error=repr(failed[0]))
                    if self._stream_task:
                        self._stream_task.cancel()
                    return
            r = self._reader
            if (
                r is not None and not self.paused and not self._handling
                and r.queue_idle() and self.tracker.is_idle()
            ):  # fmt: skip
                self.tracker.advance_idle(r.idle_lsn)

    async def _checkpoint_loop(self) -> None:
        while True:
            await asyncio.sleep(self.settings.engine.checkpoint_interval)
            await self._save_checkpoint()

    async def _save_checkpoint(self) -> None:
        lsn = self.tracker.safe_lsn
        if lsn == self._saved_lsn and not self.registry.dirty:
            return
        self.state.confirmed_lsn = max(self.state.confirmed_lsn, lsn)
        self.state.schemas = self.registry.snapshot()
        try:
            await self.checkpoint.save(self.state)
            self._saved_lsn = lsn
            self.registry.dirty = False
        except Exception as exc:  # checkpoint is advisory: the slot is authoritative
            log.warning("checkpoint_save_failed", error=str(exc))

    async def _monitor_loop(self) -> None:
        """Poll Postgres for replication lag / retained WAL (the metrics that page you at 3am)."""
        from walflow.core.lsn import parse_lsn

        while True:
            try:
                async with await self.admin.connect() as conn:
                    row = await (
                        await conn.execute(
                            """SELECT pg_current_wal_lsn()::text AS cur,
                                      confirmed_flush_lsn::text AS flush, restart_lsn::text AS restart
                               FROM pg_replication_slots WHERE slot_name = %s""",
                            (self.settings.source.slot,),
                        )
                    ).fetchone()
                if row and row["cur"]:
                    cur = parse_lsn(row["cur"])
                    self._server_lsn = cur
                    if row["flush"]:
                        self._lag_bytes = max(0, cur - parse_lsn(row["flush"]))
                        self.metrics.replication_lag_bytes.set(self._lag_bytes)
                    if row["restart"]:
                        self.metrics.slot_retained_bytes.set(max(0, cur - parse_lsn(row["restart"])))
                self._dlq_size = await self.dlq.count()
                self.metrics.dlq_size.set(self._dlq_size)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.debug("monitor_poll_failed", error=str(exc))
            await asyncio.sleep(self.settings.engine.monitor_interval)

    # ------------------------------------------------------------------ shutdown -----------
    async def _shutdown(self) -> None:
        self._phase_label = "stopping"
        for t in self._bg:
            t.cancel()
        await asyncio.gather(*self._bg, return_exceptions=True)
        if self._stream_task and not self._stream_task.done():
            self._stream_task.cancel()
            await asyncio.gather(self._stream_task, return_exceptions=True)
        drained = await self.drain(self.settings.engine.drain_timeout)
        if not drained:
            log.warning("shutdown_drain_timeout", in_flight=self.tracker.pending_total)
        if self._reader is not None:
            await self._reader.stop()  # sends the final acknowledgement on its way out
        await self._save_checkpoint()
        for p in self.pipelines:
            with contextlib.suppress(Exception):
                await p.stop()
        for closer in (self.checkpoint.close, self.dlq.close):
            with contextlib.suppress(Exception):
                await closer()
        log.info("engine_stopped", confirmed_lsn=format_lsn(self.tracker.safe_lsn))
