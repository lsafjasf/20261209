"""A token bucket for optional background-sync I/O limiting."""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional


class RateLimiter:
    """Limit aggregate sync bytes per second.

    ``rate=None`` means unlimited. The limiter is thread-safe and can be
    shared by concurrent sync workers. A bucket can spend at most one second
    of rate as burst, so throttling stays smooth without per-chunk stalls.
    """

    def __init__(
        self,
        rate: Optional[float],
        *,
        burst_seconds: float = 1.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate is not None and rate <= 0:
            raise ValueError("rate must be positive or None")
        if burst_seconds <= 0:
            raise ValueError("burst_seconds must be positive")
        self.rate = rate
        self.capacity = float("inf") if rate is None else max(rate * burst_seconds, 1.0)
        self._tokens = self.capacity
        self._clock = clock
        self._sleep = sleep
        self._updated = clock()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = self._clock()
        elapsed = max(0.0, now - self._updated)
        self._updated = now
        if self.rate is None:
            self._tokens = self.capacity
        else:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)

    def consume(self, amount: int) -> float:
        """Wait until ``amount`` bytes may be transferred; return waited seconds."""

        if amount < 0:
            raise ValueError("amount must be non-negative")
        if self.rate is None or amount == 0:
            return 0.0
        remaining = float(amount)
        waited = 0.0
        while remaining > 0:
            with self._lock:
                self._refill()
                if self._tokens > 0:
                    taken = min(remaining, self._tokens)
                    self._tokens -= taken
                    remaining -= taken
                    continue
                needed = min(remaining, self.capacity - self._tokens)
                delay = needed / self.rate
            if delay > 0:
                self._sleep(delay)
                waited += delay
        return waited

    def available(self) -> float:
        if self.rate is None:
            return float("inf")
        with self._lock:
            self._refill()
            return self._tokens
