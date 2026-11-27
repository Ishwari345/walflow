"""Extension points.

Everything swappable in walflow is one of these four small interfaces. The engine
only ever talks to them, never to concrete classes, which is what keeps the
components loosely coupled (and trivially fakeable in tests).
"""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from typing import Any

from walflow.core.events import Event


class Sink(abc.ABC):
    """Destination for events.

    Contract: ``send_batch`` must either deliver *every* event in the batch or
    raise. It must be safe to call again with the same events (at-least-once).
    Raise ``RetryableSinkError`` for transient problems, ``PermanentSinkError``
    when the events themselves are unacceptable.
    """

    #: Upper bound on batch size the worker may hand to ``send_batch``.
    max_batch_size: int = 100

    def __init__(self, name: str) -> None:
        self.name = name

    async def start(self) -> None:  # noqa: B027 - optional hook
        """Open connections. Called once before any delivery."""

    @abc.abstractmethod
    async def send_batch(self, events: list[Event]) -> None: ...

    async def close(self) -> None:  # noqa: B027 - optional hook
        """Flush and release resources."""


class Transformer(abc.ABC):
    """Pure(ish) function over events. Return ``None`` to drop the event."""

    @abc.abstractmethod
    def apply(self, event: Event) -> Event | None: ...


@dataclass(slots=True)
class CheckpointState:
    """What we persist between runs.

    ``phase``: ``new`` (nothing done), ``snapshotting`` (initial copy in
    progress), ``streaming`` (snapshot done / not needed; slot is authoritative).
    ``confirmed_lsn``: highest LSN we have acknowledged to Postgres.
    ``schemas``: last known schema fingerprint+version per table.
    """

    phase: str = "new"
    confirmed_lsn: int = 0
    slot: str | None = None
    schemas: dict[str, dict[str, Any]] = field(default_factory=dict)


class CheckpointStore(abc.ABC):
    @abc.abstractmethod
    async def load(self) -> CheckpointState: ...

    @abc.abstractmethod
    async def save(self, state: CheckpointState) -> None: ...

    async def close(self) -> None:  # noqa: B027
        """Release resources."""


@dataclass(slots=True)
class DeadLetter:
    entry_id: str
    sink: str
    error: str
    attempts: int
    failed_at: float
    event: Event


class DeadLetterStore(abc.ABC):
    @abc.abstractmethod
    async def add(self, sink: str, event: Event, error: str, attempts: int) -> None: ...

    @abc.abstractmethod
    async def list_items(self, limit: int = 100) -> list[DeadLetter]: ...

    @abc.abstractmethod
    async def count(self) -> int: ...

    @abc.abstractmethod
    async def remove(self, entry_ids: list[str]) -> int: ...

    async def close(self) -> None:  # noqa: B027
        """Release resources."""
