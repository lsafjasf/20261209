"""Pure in-memory merge state: order-independent LWW with exact dedup.

Correctness contract:
  * The current value of a key only ever moves to a *dominating* event
    (higher version, tie broken by event id). A late, older event therefore
    can never roll the current value backwards.
  * Every event id is recorded in ``seen`` before any state change, and an
    id already in ``seen`` is rejected as a duplicate, so an event is applied
    at most once - including re-delivery after a crash, because ``seen`` is
    rebuilt from the durable log / checkpoint during recovery.
  * The merge is a function of the *set* of unique events, not their order:
    replaying the same events in any permutation converges to identical state.
"""

from __future__ import annotations
import threading
from typing import Any, Iterable

from .event import Event, IngestResult, dominates


class MergeState:
    def __init__(self) -> None:
        self._seen: set[str] = set()
        self._current: dict[str, tuple[int, str, Any]] = {}
        self._lock = threading.RLock()

    def ingest(self, event: Event) -> IngestResult:
        """Merge one event. Safe to call concurrently."""
        with self._lock:
            if event.event_id in self._seen:
                return IngestResult.DUPLICATE
            # Register identity first: every later delivery is provably a dup.
            self._seen.add(event.event_id)

            incumbent = self._current.get(event.key)
            if incumbent is None:
                self._current[event.key] = (
                    event.version,
                    event.event_id,
                    event.value,
                )
                return IngestResult.APPLIED

            incumbent_event = Event(
                event_id=incumbent[1],
                key=event.key,
                version=incumbent[0],
                value=incumbent[2],
            )
            if dominates(event, incumbent_event):
                self._current[event.key] = (
                    event.version,
                    event.event_id,
                    event.value,
                )
                return IngestResult.APPLIED
            return IngestResult.SUPPRESSED

    def replay(self, events: Iterable[Event]) -> dict[IngestResult, int]:
        """Merge a backlog of events. Returns per-outcome counters."""
        counts = {
            IngestResult.APPLIED: 0,
            IngestResult.SUPPRESSED: 0,
            IngestResult.DUPLICATE: 0,
        }
        for event in events:
            counts[self.ingest(event)] += 1
        return counts

    def current_value(self, key: str) -> Any:
        with self._lock:
            entry = self._current.get(key)
            return None if entry is None else entry[2]

    def current_version(self, key: str) -> int | None:
        with self._lock:
            entry = self._current.get(key)
            return None if entry is None else entry[0]

    def is_seen(self, event_id: str) -> bool:
        with self._lock:
            return event_id in self._seen

    def keys(self) -> list[str]:
        with self._lock:
            return sorted(self._current)

    def export(self) -> dict[str, Any]:
        """Serializable materialized view used by atomic checkpoints."""
        with self._lock:
            return {
                "seen": sorted(self._seen),
                "tables": {
                    key: [entry[0], entry[1], entry[2]]
                    for key, entry in sorted(self._current.items())
                },
            }

    def load_export(self, data: dict[str, Any]) -> None:
        with self._lock:
            self._seen = set(data["seen"])
            self._current = {
                key: (entry[0], entry[1], entry[2])
                for key, entry in data["tables"].items()
            }

    @property
    def seen_count(self) -> int:
        with self._lock:
            return len(self._seen)

    @property
    def key_count(self) -> int:
        with self._lock:
            return len(self._current)
