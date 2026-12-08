"""Exponential backoff for restart scheduling, capped at 60 seconds."""

from __future__ import annotations


class Backoff:
    def __init__(self, base: float = 0.2, factor: float = 2.0, maximum: float = 60.0):
        if base <= 0:
            raise ValueError("base must be positive")
        self.base = base
        self.factor = factor
        self.maximum = maximum
        self._failures = 0

    def next(self) -> float:
        """Delay for the upcoming restart, then grow for consecutive failures."""
        delay = min(self.maximum, self.base * (self.factor ** self._failures))
        self._failures += 1
        return delay

    def reset(self) -> None:
        """Call after a run long enough to be considered stable."""
        self._failures = 0

    @property
    def failures(self) -> int:
        return self._failures
