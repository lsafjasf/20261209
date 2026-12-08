"""Bandwidth reservation and tail-latency feedback control.

Migration traffic is capped by a token bucket whose rate never exceeds the
configured reservation (default: at most 80% of link bandwidth, leaving 20%
for online traffic).  An adaptive controller watches foreground latency and
multiplicatively backs off when the p99 ratio approaches the 1.2 budget, then
additively probes for spare capacity once latency recovers.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Protocol


class Clock(Protocol):
    def now(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...


class WallClock:
    import time as _time

    def now(self) -> float:
        return self._time.monotonic()

    def sleep(self, seconds: float) -> None:
        self._time.sleep(max(0.0, seconds))


class SimClock:
    """Deterministic clock for tests: sleep advances virtual time instantly."""

    def __init__(self) -> None:
        self._now = 0.0

    def now(self) -> float:
        return self._now

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            self._now += seconds


@dataclass
class TokenBucket:
    rate_bytes_per_sec: float
    burst_bytes: float
    clock: Clock
    _tokens: float = 0.0
    _last: float = 0.0

    def __post_init__(self) -> None:
        self._tokens = self.burst_bytes
        self._last = self.clock.now()

    def acquire(self, size_bytes: int) -> float:
        """Consume tokens, advancing the clock while waiting; return wait time.

        A request larger than the burst capacity is served in one wait rather
        than looping: the bucket is refilled to exactly the needed amount.
        """
        elapsed = self.clock.now() - self._last
        self._tokens = min(
            self.burst_bytes,
            self._tokens + elapsed * self.rate_bytes_per_sec,
        )
        if self._tokens >= size_bytes:
            self._tokens -= size_bytes
            self._last = self.clock.now()
            return 0.0
        deficit = size_bytes - self._tokens
        wait = deficit / self.rate_bytes_per_sec
        self.clock.sleep(wait)
        self._last = self.clock.now()
        # The wait accrued exactly ``deficit`` tokens; the request is served
        # immediately and leaves no negative token balance behind.
        self._tokens = 0.0
        return wait


class LoadMonitor:
    """Tracks foreground request latency against a fixed baseline.

    Percentiles are computed over a rolling window so old overload samples
    cannot permanently bias the controller after traffic recovers.
    """

    def __init__(self, baseline_latency: float, window_size: int = 100) -> None:
        if baseline_latency <= 0:
            raise ValueError("baseline_latency must be positive")
        self._baseline = baseline_latency
        self._window_size = window_size
        self._samples: list[float] = []

    def record(self, latency: float) -> None:
        self._samples.append(latency)
        if len(self._samples) > self._window_size:
            del self._samples[: len(self._samples) - self._window_size]

    def percentile(self, quantile: float) -> float:
        if not self._samples:
            return self._baseline
        if len(self._samples) < 5:
            # With a handful of probes the most recent worst case is the
            # conservative p-tail estimate; a single probe represents itself.
            return max(self._samples)
        ordered = sorted(self._samples)
        index = min(len(ordered) - 1, math.ceil(quantile * len(ordered)) - 1)
        return ordered[index]

    def p99_ratio(self) -> float:
        return self.percentile(0.99) / self._baseline


class AdaptiveThrottler:
    """AIMD controller keeping p99 latency at most ``latency_budget`` x baseline."""

    def __init__(
        self,
        max_rate_bytes_per_sec: float,
        clock: Clock,
        *,
        latency_budget: float = 1.2,
        min_rate_bytes_per_sec: float | None = None,
        decrease_factor: float = 0.8,
        increase_step: float = 0.05,
        burst_bytes: float | None = None,
    ) -> None:
        self.max_rate = float(max_rate_bytes_per_sec)
        # Default floor: 1% of the reservation keeps migration alive instead
        # of collapsing to byte-per-second rates under sustained contention.
        self.min_rate = float(
            min_rate_bytes_per_sec
            if min_rate_bytes_per_sec is not None
            else max(1.0, max_rate_bytes_per_sec * 0.01)
        )
        self.latency_budget = latency_budget
        self.decrease_factor = decrease_factor
        self.increase_step = increase_step
        self.current_rate = self.max_rate
        self.clock = clock
        self.bucket = TokenBucket(
            self.current_rate,
            burst_bytes if burst_bytes is not None else self.current_rate,
            clock,
        )

    def acquire(self, size_bytes: int) -> float:
        return self.bucket.acquire(size_bytes)

    def observe_p99_ratio(self, ratio: float) -> float:
        """Adjust the rate from a fresh p99/baseline observation."""
        if ratio >= self.latency_budget:
            self.current_rate = max(
                self.min_rate, self.current_rate * self.decrease_factor
            )
        else:
            headroom = (self.latency_budget - ratio) / self.latency_budget
            self.current_rate = min(
                self.max_rate,
                self.current_rate + self.max_rate * self.increase_step * headroom,
            )
        self.bucket.rate_bytes_per_sec = self.current_rate
        return self.current_rate

    def set_target_rate(self, rate_bytes_per_sec: float) -> None:
        """Clamp a rate computed by an external closed-loop controller."""
        self.current_rate = min(
            self.max_rate, max(self.min_rate, float(rate_bytes_per_sec))
        )
        self.bucket.rate_bytes_per_sec = self.current_rate

    def accommodate_request(self, size_bytes: int) -> None:
        """Grow burst capacity so a single object never exceeds the bucket."""
        if size_bytes > self.bucket.burst_bytes:
            self.bucket.burst_bytes = float(size_bytes)
            self.bucket._tokens = float(size_bytes)


@dataclass
class LinkSimulator:
    """Contention model used by tests to turn utilization into latency.

    multiplier(u) = 1 + contention * u ** 2, calibrated so the multiplier
    reaches the latency budget exactly at u = utilization_cap (default 0.8).
    """

    link_rate_bytes_per_sec: float
    utilization_cap: float = 0.8
    latency_budget: float = 1.2
    baseline_latency: float = 1.0

    @property
    def contention(self) -> float:
        return (self.latency_budget - 1.0) / self.utilization_cap**2

    def utilization(self, offered_bytes_per_sec: float) -> float:
        return min(1.0, offered_bytes_per_sec / self.link_rate_bytes_per_sec)

    def foreground_latency(self, offered_bytes_per_sec: float) -> float:
        utilization = self.utilization(offered_bytes_per_sec)
        return self.baseline_latency * (1.0 + self.contention * utilization**2)
