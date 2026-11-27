"""Prometheus metrics.

One ``Metrics`` object per engine, backed by its *own* registry (not the global
one) so tests can create many engines in one process without "duplicated
timeseries" errors.
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)


class Metrics:
    def __init__(self, pipeline: str = "default") -> None:
        self.registry = CollectorRegistry()
        self.pipeline = pipeline
        r = self.registry
        self.events_received = Counter(
            "walflow_events_received_total", "Change events decoded from the WAL.", ["op"], registry=r
        )
        self.events_delivered = Counter(
            "walflow_events_delivered_total", "Events acknowledged by a sink.", ["sink"], registry=r
        )
        self.delivery_failures = Counter(
            "walflow_delivery_failures_total", "Failed delivery attempts.", ["sink", "kind"], registry=r
        )
        self.retries = Counter("walflow_retries_total", "Delivery retries.", ["sink"], registry=r)
        self.dead_lettered = Counter(
            "walflow_dead_lettered_total", "Events parked in the dead-letter queue.", ["sink"], registry=r
        )
        self.e2e_latency = Histogram(
            "walflow_end_to_end_latency_seconds",
            "Commit time in Postgres -> acknowledged by sink (needs synchronised clocks).",
            ["sink"],
            buckets=_LATENCY_BUCKETS,
            registry=r,
        )
        self.pipeline_latency = Histogram(
            "walflow_pipeline_latency_seconds",
            "Time inside walflow: decoded -> acknowledged by sink (monotonic clock).",
            ["sink"],
            buckets=_LATENCY_BUCKETS,
            registry=r,
        )
        self.batch_size = Histogram(
            "walflow_sink_batch_size",
            "Events per sink call.",
            ["sink"],
            buckets=(1, 2, 5, 10, 25, 50, 100, 250, 500),
            registry=r,
        )
        self.queue_depth = Gauge(
            "walflow_queue_depth", "Events waiting in a sink's partition queues.", ["sink"], registry=r
        )
        self.in_flight = Gauge(
            "walflow_in_flight_events", "Events delivered to queues but not yet acknowledged.", registry=r
        )
        self.confirmed_lsn = Gauge(
            "walflow_confirmed_lsn", "Highest LSN acknowledged to Postgres (as an integer).", registry=r
        )
        self.replication_lag_bytes = Gauge(
            "walflow_replication_lag_bytes",
            "pg_current_wal_lsn() - confirmed_flush_lsn of the slot.",
            registry=r,
        )
        self.slot_retained_bytes = Gauge(
            "walflow_slot_retained_wal_bytes",
            "WAL Postgres must keep on disk for this slot (pg_current_wal_lsn() - restart_lsn).",
            registry=r,
        )
        self.reader_connected = Gauge(
            "walflow_reader_connected", "1 if the replication stream is connected.", registry=r
        )
        self.circuit_state = Gauge(
            "walflow_circuit_state",
            "Sink circuit breaker: 0 closed, 1 half-open, 2 open.",
            ["sink"],
            registry=r,
        )
        self.snapshot_rows = Counter(
            "walflow_snapshot_rows_total", "Rows emitted by the initial snapshot.", registry=r
        )
        self.schema_changes = Counter(
            "walflow_schema_changes_total", "Table schema changes observed.", ["table"], registry=r
        )
        self.dlq_size = Gauge("walflow_dlq_size", "Entries in the dead-letter queue.", registry=r)
        self.session_restarts = Counter(
            "walflow_reader_restarts_total", "Replication reconnects.", registry=r
        )

    def render(self) -> bytes:
        return generate_latest(self.registry)
