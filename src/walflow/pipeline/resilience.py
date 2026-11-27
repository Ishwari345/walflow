"""Retry/backoff and circuit breaker, the two halves of surviving a flaky sink."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Exponential backoff with jitter.

    delay(n) = min(max_delay, base * 2^(n-1)), then randomised into [delay/2, delay]
    ("equal jitter"). The randomness stops many partitions from retrying in lockstep
    and hammering a recovering sink (the "thundering herd").
    """

    base_delay: float = 0.2
    max_delay: float = 30.0

    def delay(self, attempt: int, rng: Callable[[], float] = random.random) -> float:
        capped = min(self.max_delay, self.base_delay * (2 ** max(0, attempt - 1)))
        return float(capped / 2 + rng() * capped / 2)


CLOSED, HALF_OPEN, OPEN = "closed", "half_open", "open"


class CircuitBreaker:
    """Stops us from hammering a sink that is clearly down.

    closed     -> normal operation; consecutive failures are counted.
    open       -> after ``threshold`` consecutive failures, all callers wait ``reset_timeout``.
    half_open  -> after the timeout exactly ONE probe call is let through; success closes the
                  circuit, failure re-opens it.

    Callers never get an error from an open circuit; they simply wait. That is intentional:
    waiting does not burn the event's retry budget while the outage lasts.
    """

    def __init__(
        self,
        threshold: int = 5,
        reset_timeout: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.threshold = threshold
        self.reset_timeout = reset_timeout
        self._clock = clock
        self.state = CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._probing = False

    async def wait_until_allowed(self) -> None:
        while True:
            if self.state == CLOSED:
                return
            if self.state == OPEN:
                remaining = self._opened_at + self.reset_timeout - self._clock()
                if remaining > 0:
                    await asyncio.sleep(min(remaining, 0.25))
                    continue
                self.state = HALF_OPEN
                self._probing = False
            if self.state == HALF_OPEN:
                if not self._probing:
                    self._probing = True  # this caller is the probe
                    return
                await asyncio.sleep(0.05)

    def record_success(self) -> None:
        self.state = CLOSED
        self._failures = 0
        self._probing = False

    def record_failure(self) -> None:
        self._failures += 1
        if self.state == HALF_OPEN or self._failures >= self.threshold:
            self.state = OPEN
            self._opened_at = self._clock()
            self._probing = False

    @property
    def metric_value(self) -> int:
        return {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}[self.state]
