"""Window lifecycle, mutable window state and immutable query snapshots."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .aggregator import KeyAggregate
from .event import Event


class WindowStatus(Enum):
    OPEN = "open"
    """Watermark has not reached the window end; on-time events apply."""

    CLOSED = "closed"
    """Past the watermark close line but inside the allowed-lateness horizon;
    late events are still accepted and corrected via the recompute queue."""

    FINALIZED = "finalized"
    """Allowed lateness elapsed; the value is final and heavy state (the
    dedup id set and per-key aggregates) has been released."""


@dataclass(frozen=True, slots=True)
class WindowResult:
    """Immutable query answer.

    A new instance is published only when the window's value actually
    changes. Unchanged queries keep returning the very same object, so late
    corrections to one window never make already-displayed results of other
    windows jump.
    """

    window_start: float
    window_end: float
    status: WindowStatus
    version: int
    keys: dict[str, KeyAggregate]

    @property
    def total_count(self) -> int:
        return sum(item.count for item in self.keys.values())


@dataclass(slots=True)
class WindowState:
    """Mutable per-window state.

    ``seen`` is the dedup set for this window only. It is the dominant
    memory consumer and is released at finalization time, so retained state
    never grows beyond the 1.2 x window-size horizon.
    """

    start: float
    end: float
    status: WindowStatus = WindowStatus.OPEN
    keys: dict[str, KeyAggregate] = field(default_factory=dict)
    seen: set[int] = field(default_factory=set)
    version: int = 0
    last_result: WindowResult | None = None

    def apply(self, event: Event) -> bool:
        """Apply one event. Returns False if it is a duplicate."""
        if event.event_id in self.seen:
            return False
        self.seen.add(event.event_id)
        aggregate = self.keys.get(event.key)
        if aggregate is None:
            aggregate = KeyAggregate()
            self.keys[event.key] = aggregate
        aggregate.apply(event.value)
        self.version += 1
        return True

    def contains(self, event_id: int) -> bool:
        return event_id in self.seen

    def snapshot(self) -> WindowResult:
        """Return a cached snapshot, rebuilding it only after a real change."""
        if self.last_result is None or self.last_result.version != self.version:
            keys = {
                key: aggregate.snapshot()
                for key, aggregate in sorted(self.keys.items())
            }
            self.last_result = WindowResult(
                self.start, self.end, self.status, self.version, keys
            )
        elif self.last_result.status != self.status:
            self.last_result = WindowResult(
                self.start,
                self.end,
                self.status,
                self.version,
                dict(self.last_result.keys),
            )
        return self.last_result

    def release_heavy_state(self) -> WindowResult:
        """Free the dedup set and aggregates; keep only the final snapshot."""
        result = self.snapshot()
        self.seen = set()
        self.keys = {}
        return result
