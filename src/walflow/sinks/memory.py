"""In-memory sinks for tests, demos and benchmarks."""

from __future__ import annotations

import asyncio
from typing import Any

from walflow.core.events import Event
from walflow.core.interfaces import Sink
from walflow.sinks.registry import register_sink


class MemorySink(Sink):
    """Keeps every event it receives. Optionally fails on demand (for tests)."""

    max_batch_size = 100

    def __init__(self, name: str = "memory", *, delay: float = 0.0) -> None:
        super().__init__(name)
        self.events: list[Event] = []
        self.calls = 0
        self.delay = delay
        self.fail_next: list[Exception] = []  # exceptions to raise on upcoming calls, in order

    async def send_batch(self, events: list[Event]) -> None:
        self.calls += 1
        if self.delay:
            await asyncio.sleep(self.delay)
        if self.fail_next:
            raise self.fail_next.pop(0)
        self.events.extend(events)


class NullSink(Sink):
    """Counts and discards. Used to benchmark the engine without sink overhead."""

    max_batch_size = 500

    def __init__(self, name: str = "null") -> None:
        super().__init__(name)
        self.count = 0

    async def send_batch(self, events: list[Event]) -> None:
        self.count += len(events)


@register_sink("memory")
def _memory(name: str, options: dict[str, Any]) -> Sink:
    return MemorySink(name, delay=float(options.get("delay", 0.0)))


@register_sink("null")
def _null(name: str, options: dict[str, Any]) -> Sink:
    return NullSink(name)
