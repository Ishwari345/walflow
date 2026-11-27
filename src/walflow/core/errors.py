"""Exception hierarchy.

The split between *retryable* and *permanent* sink errors drives the whole
delivery state machine: retryable => back off and try again, permanent => the
message itself is bad (poison) so it goes to the dead-letter queue.
"""

from __future__ import annotations


class WalflowError(Exception):
    """Base class for all walflow errors."""


class ConfigError(WalflowError):
    """Invalid or inconsistent configuration."""


class PreflightError(WalflowError):
    """The source database is not set up for logical replication."""


class SourceError(WalflowError):
    """Replication connection / stream failure (usually recoverable by reconnecting)."""


class ProtocolError(WalflowError):
    """A pgoutput message could not be parsed."""


class SlotLostError(WalflowError):
    """We have a checkpoint but the replication slot is gone: changes may have been lost."""


class SinkError(WalflowError):
    """Base class for sink delivery failures."""


class RetryableSinkError(SinkError):
    """Transient failure (timeout, 5xx, connection refused). Safe to retry."""

    def __init__(self, message: str, *, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class PermanentSinkError(SinkError):
    """The sink rejected this event and retrying will not help (e.g. HTTP 400)."""
