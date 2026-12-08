"""Event model and ingestion outcomes for the windowing engine."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class IngestStatus(Enum):
    """Outcome of :meth:`WindowEngine.add`."""

    ACCEPTED = "accepted"
    """Applied immediately to an open window and visible in queries."""

    BUFFERED = "buffered"
    """Late event for a closed window; correction is deferred to the
    background recompute queue (at most ``recompute_delay`` seconds)."""

    DUPLICATE = "duplicate"
    """Event id already seen within the retained window range; ignored."""

    DROPPED_LATE = "dropped_late"
    """Event belongs to a window older than the retention horizon
    (1.2 x window size); its state has already been released."""


@dataclass(frozen=True, slots=True)
class Event:
    """One stream event.

    ``event_id`` must be unique per logical event: retried/replayed copies of
    the same event must carry the same id so the engine can dedup them.
    """

    event_id: int
    timestamp: float
    key: str
    value: float = 1.0

    def __post_init__(self) -> None:
        if self.timestamp < 0:
            raise ValueError("event timestamp must be non-negative")
