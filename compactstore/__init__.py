"""compactstore: crash-safe LSM-style store with background compaction.

Public API:

* :class:`CompactStore` -- the engine (open by passing a data directory).
* :class:`EngineConfig` -- tunables for flush/compaction thresholds.
* Exceptions in :mod:`compactstore.errors`.
"""

from .engine import CompactStore, EngineConfig
from .errors import (
    ClosedError,
    CompactStoreError,
    CorruptRecordError,
    NotFoundError,
    WriteBackpressureTimeout,
)

__all__ = [
    "CompactStore",
    "EngineConfig",
    "ClosedError",
    "CompactStoreError",
    "CorruptRecordError",
    "NotFoundError",
    "WriteBackpressureTimeout",
]
