"""Windowing engine: dedup, late-event correction and bounded state."""

from .engine import (
    MAX_RECOMPUTE_DELAY,
    RETENTION_FACTOR,
    EngineStats,
    WindowEngine,
)
from .event import Event, IngestStatus
from .window import WindowResult, WindowState, WindowStatus

__all__ = [
    "MAX_RECOMPUTE_DELAY",
    "RETENTION_FACTOR",
    "EngineStats",
    "WindowEngine",
    "Event",
    "IngestStatus",
    "WindowResult",
    "WindowState",
    "WindowStatus",
]
