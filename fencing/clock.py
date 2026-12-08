"""Clocks used by the coordinator.

Production code uses ``MonotonicClock`` (``time.monotonic``). Tests inject
``ManualClock`` so lease expiry and takeover deadlines are deterministic
without sleeping for a real TTL.
"""

from __future__ import annotations

import time


class MonotonicClock:
    """Wall clock backed by ``time.monotonic`` (never jumps backwards)."""

    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


class ManualClock:
    """Deterministic clock: time only moves when ``advance`` is called."""

    def __init__(self, start: float = 1000.0) -> None:
        self._now = start

    def now(self) -> float:
        return self._now

    def sleep(self, seconds: float) -> None:
        # ManualClock never blocks real time; callers advance the clock
        # explicitly to simulate the passage of time.
        return None

    def advance(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        self._now += seconds
