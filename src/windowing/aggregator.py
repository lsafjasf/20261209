"""Per-key aggregates used by window state.

Aggregates are plain data containers so they stay cheap under 2x traffic.
They support delta merging, which lets late-event corrections update a window
in place instead of rebuilding (and wholesale replacing) a window result.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class KeyAggregate:
    """Running count/sum for one key inside one window."""

    count: int = 0
    total: float = 0.0

    def apply(self, value: float) -> None:
        self.count += 1
        self.total += value

    def merge(self, other: KeyAggregate) -> None:
        self.count += other.count
        self.total += other.total

    def snapshot(self) -> KeyAggregate:
        return KeyAggregate(self.count, self.total)
