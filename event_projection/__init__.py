"""Online event projection with shadow-rebuild and atomic version switch.

Readers never observe a half-built projection: every query is pinned to one
immutable version table, and a rebuild becomes visible through a single
metadata flip inside one transaction.
"""

from .store import EventStore, connect, schema_version
from .rebuild import ReaderView, RebuildCoordinator, RebuildError

__all__ = [
    "EventStore",
    "ReaderView",
    "RebuildCoordinator",
    "RebuildError",
    "connect",
    "schema_version",
]
