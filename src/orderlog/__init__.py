"""Out-of-order event merge engine with crash-safe exactly-once recovery."""

from .event import Event, IngestResult
from .engine import CatchUpStats, MergeEngine
from .state import MergeState

__all__ = [
    "Event",
    "IngestResult",
    "CatchUpStats",
    "MergeEngine",
    "MergeState",
]
