"""Shared resource limiters.

BandwidthLimiter: process-wide token bucket so aggregate upload throughput
across all worker threads never exceeds the configured rate.

TempSpaceManager: bounded semaphore over temporary-disk bytes; workers must
acquire budget before staging a chunk and release it right after upload, so
peak temp usage stays within the configured cap.
"""

from __future__ import annotations

import threading
import time


class BandwidthLimiter:
    """Token-bucket rate limiter, safe for concurrent threads."""

    def __init__(self, rate_bytes_per_sec: float, clock=time.monotonic, sleep=time.sleep):
        if rate_bytes_per_sec <= 0:
            raise ValueError("rate must be positive")
        self.rate = float(rate_bytes_per_sec)
        self._capacity = self.rate  # 1s burst allowance
        self._tokens = self._capacity
        self._last = clock()
        self._lock = threading.Lock()
        self._clock = clock
        self._sleep = sleep

    def consume(self, nbytes: int) -> None:
        """Block until `nbytes` worth of bandwidth budget is available."""
        remaining = nbytes
        while remaining > 0:
            with self._lock:
                now = self._clock()
                self._tokens = min(self._capacity, self._tokens + (now - self._last) * self.rate)
                self._last = now
                if self._tokens > 0:
                    take = min(remaining, self._tokens)
                    self._tokens -= take
                    remaining -= take
                    if remaining == 0:
                        return
                # Wait until enough tokens accumulate for the next slice,
                # so we sleep in coarse chunks instead of busy-looping.
                want = min(remaining, self._capacity)
                wait = max(want - self._tokens, 0.0) / self.rate
            self._sleep(wait)


class TempSpaceExceeded(RuntimeError):
    pass


class TempSpaceManager:
    """Tracks temp-disk bytes in use; blocks (or fails) beyond the cap."""

    def __init__(self, limit_bytes: int):
        if limit_bytes <= 0:
            raise ValueError("limit must be positive")
        self.limit = limit_bytes
        self._used = 0
        self._peak = 0
        self._cond = threading.Condition()

    def acquire(self, nbytes: int, timeout: float | None = None) -> None:
        if nbytes > self.limit:
            raise TempSpaceExceeded(
                f"chunk of {nbytes} bytes can never fit temp limit {self.limit}"
            )
        with self._cond:
            ok = self._cond.wait_for(
                lambda: self._used + nbytes <= self.limit, timeout=timeout
            )
            if not ok:
                raise TempSpaceExceeded(f"timed out acquiring {nbytes} temp bytes")
            self._used += nbytes
            self._peak = max(self._peak, self._used)

    def release(self, nbytes: int) -> None:
        with self._cond:
            self._used -= nbytes
            if self._used < 0:
                self._used = 0
            self._cond.notify_all()

    @property
    def used(self) -> int:
        with self._cond:
            return self._used

    @property
    def peak(self) -> int:
        with self._cond:
            return self._peak
