"""Foreground-friendly pacing for background tier migration."""

from __future__ import annotations

import threading
import time
from collections import deque


class LatencyWindow:
    """A small rolling window used for p99 foreground latency."""

    def __init__(self, size: int = 256) -> None:
        if size <= 0:
            raise ValueError("latency window size must be positive")
        self._samples: deque[float] = deque(maxlen=size)
        self._lock = threading.Lock()

    def add(self, milliseconds: float) -> None:
        with self._lock:
            self._samples.append(float(milliseconds))

    def snapshot(self) -> list[float]:
        with self._lock:
            return list(self._samples)

    def percentile(self, fraction: float) -> float:
        if not 0.0 <= fraction <= 1.0:
            raise ValueError("percentile must be in [0, 1]")
        samples = self.snapshot()
        if not samples:
            return 0.0
        ordered = sorted(samples)
        index = min(len(ordered) - 1, int(round(fraction * (len(ordered) - 1))))
        return ordered[index]


class MigrationGovernor:
    """Pace migration between 80% and 100% of a configured baseline rate.

    Full speed is used while foreground p99 is healthy.  As latency grows,
    the rate is reduced, but never below ``baseline / max_slowdown``.  With
    the default 1.25 slowdown the migration duration can grow by at most 25%;
    readers keep priority without turning migration into an unbounded stall.
    """

    def __init__(
        self,
        baseline_bytes_per_sec: float | None,
        *,
        max_slowdown: float = 1.25,
        target_p99_ms: float = 50.0,
        latency_window: int = 256,
    ) -> None:
        if max_slowdown < 1.0:
            raise ValueError("max_slowdown must be at least 1.0")
        if target_p99_ms <= 0:
            raise ValueError("target_p99_ms must be positive")
        self.baseline_bytes_per_sec = (
            float(baseline_bytes_per_sec)
            if baseline_bytes_per_sec is not None
            else None
        )
        self.max_slowdown = float(max_slowdown)
        self.target_p99_ms = float(target_p99_ms)
        if self.baseline_bytes_per_sec is not None:
            if self.baseline_bytes_per_sec <= 0:
                raise ValueError("baseline rate must be positive")
            self.floor_bytes_per_sec = (
                self.baseline_bytes_per_sec / self.max_slowdown
            )
            self._rate = self.baseline_bytes_per_sec
        else:
            self.floor_bytes_per_sec = 0.0
            self._rate = 0.0
        self.latencies = LatencyWindow(latency_window)
        self._lock = threading.Lock()
        self._next_token = time.perf_counter()

    @property
    def current_rate(self) -> float:
        with self._lock:
            return self._rate

    @property
    def slowdown(self) -> float:
        if self.baseline_bytes_per_sec is None:
            return 1.0
        return self.baseline_bytes_per_sec / max(self._rate, 1.0)

    def record_latency(self, milliseconds: float, tier: str = "hot") -> None:
        if tier != "hot":
            return
        self.latencies.add(milliseconds)
        if self.baseline_bytes_per_sec is None:
            return
        samples = self.latencies.snapshot()
        if len(samples) < 8:
            return
        p99 = self.latencies.percentile(0.99)
        with self._lock:
            if p99 >= self.target_p99_ms * 0.8:
                self._rate = max(self.floor_bytes_per_sec, self._rate * 0.85)
            elif p99 <= self.target_p99_ms * 0.35:
                step = self.baseline_bytes_per_sec * 0.03
                self._rate = min(self.baseline_bytes_per_sec, self._rate + step)

    def pace(self, bytes_moved: int) -> None:
        """Sleep only when the configured migration rate needs throttling."""
        if self.baseline_bytes_per_sec is None or bytes_moved <= 0:
            time.sleep(0)
            return
        rate = self.current_rate
        now = time.perf_counter()
        with self._lock:
            start = max(now, self._next_token)
            finish = start + bytes_moved / rate
            self._next_token = finish
        delay = finish - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
        else:
            time.sleep(0)

    def reset_pacing(self) -> None:
        with self._lock:
            self._next_token = time.perf_counter()

