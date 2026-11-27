"""Streaming cost-anomaly detection: the 'consumer side' of the FinOps demo.

Pure logic (no I/O) so it is unit-tested. Keeps a rolling window per service and flags a cost
that is more than ``z_threshold`` standard deviations above the recent mean.
"""

from __future__ import annotations

import statistics
from collections import OrderedDict, deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Anomaly:
    service: str
    cost: float
    mean: float
    z: float


class AnomalyDetector:
    def __init__(
        self, window: int = 50, min_samples: int = 20, z_threshold: float = 3.0, dedupe_size: int = 10_000
    ) -> None:
        self.window, self.min_samples, self.z = window, min_samples, z_threshold
        self._series: dict[str, deque[float]] = {}
        self._seen: OrderedDict[str, None] = OrderedDict()  # bounded set of processed event ids
        self._dedupe_size = dedupe_size

    def seen_before(self, event_id: str) -> bool:
        """walflow is at-least-once: after a crash the same event id can arrive twice. Skip repeats."""
        if event_id in self._seen:
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._dedupe_size:
            self._seen.popitem(last=False)
        return False

    def observe(self, service: str, cost: float) -> Anomaly | None:
        series = self._series.setdefault(service, deque(maxlen=self.window))
        result = None
        if len(series) >= self.min_samples:
            mean = statistics.fmean(series)
            std = max(statistics.pstdev(series), 0.05 * mean)  # floor: avoids false alarms on flat series
            z = (cost - mean) / std
            if z > self.z:
                result = Anomaly(service, cost, mean, z)
        series.append(cost)  # include the point afterwards so a spike does not hide itself
        return result
