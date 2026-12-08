"""Safe-reclaiming object store.

Guarantees:
  - Safety: an object pinned by an in-flight read is never unlinked
    (mis-deletions == 0).
  - Liveness: tombstoned objects are eventually reclaimed once no
    reader pins them, so disk space is always recovered.
  - Latency: reads never wait on the cleaner; the read hot path takes
    a short O(1) lock and then does a plain file read.
  - Capacity: an optional high-watermark applies backpressure so total
    disk usage stays bounded even under sustained write churn.
"""

from .store import (
    CapacityError,
    NotFoundError,
    ObjectStore,
    StoreStats,
    TornReadError,
)

__all__ = [
    "CapacityError",
    "NotFoundError",
    "ObjectStore",
    "StoreStats",
    "TornReadError",
]
