"""Shared temporary-space accounting and foreground-friendly yielding."""

from __future__ import annotations

import threading
import time


class TempSpaceBudget:
    """A process-wide hard cap for bytes staged by parallel merges.

    Reservations, rather than actual writes, are charged.  A worker reserves a
    conservative upper bound before creating any file, so N concurrent merges
    cannot jointly exceed ``limit_bytes``.
    """

    def __init__(self, limit_bytes: int):
        if limit_bytes <= 0:
            raise ValueError("temp budget must be positive")
        self.limit_bytes = int(limit_bytes)
        self._used = 0
        self._peak = 0
        self._waiters = 0
        self._reset_count = 0
        self._cond = threading.Condition()

    def acquire(self, nbytes: int, timeout: float | None = None) -> bool:
        nbytes = int(nbytes)
        if nbytes <= 0:
            return True
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            self._waiters += 1
            try:
                while self._used + nbytes > self.limit_bytes:
                    remaining = None
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return False
                    self._cond.wait(remaining)
                self._used += nbytes
                self._peak = max(self._peak, self._used)
                return True
            finally:
                self._waiters -= 1

    def try_acquire(self, nbytes: int) -> bool:
        return self.acquire(nbytes, timeout=0)

    def release(self, nbytes: int) -> None:
        nbytes = int(nbytes)
        if nbytes <= 0:
            return
        with self._cond:
            self._used = max(0, self._used - nbytes)
            self._reset_count += 1
            self._cond.notify_all()

    @property
    def used_bytes(self) -> int:
        with self._cond:
            return self._used

    @property
    def peak_bytes(self) -> int:
        with self._cond:
            return self._peak

    @property
    def waiters(self) -> int:
        with self._cond:
            return self._waiters


class YieldThrottle:
    """Cooperative pause used by merge loops to protect query tail latency."""

    def __init__(self, bytes_per_yield: int = 256 * 1024, pause: float = 0.001):
        self.bytes_per_yield = max(1, int(bytes_per_yield))
        self.pause = max(0.0, float(pause))
        self._pending = 0

    def account(self, nbytes: int) -> None:
        self._pending += nbytes
        if self._pending >= self.bytes_per_yield:
            self._pending = 0
            if self.pause:
                time.sleep(self.pause)
            else:
                time.sleep(0)

