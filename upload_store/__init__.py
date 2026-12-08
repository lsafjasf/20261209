"""Chunked content-addressed object store with a safe upload lifecycle.

Lifecycle guarantees:
- Incomplete uploads are never visible through list/get (atomic commit).
- Concurrent uploads of identical content converge to a single object.
- Aborted/failed uploads release staging quota immediately and their
  leftover data is bounded and reclaimable via garbage collection.
"""

from .store import (
    ObjectStore,
    UploadSession,
    ObjectNotFoundError,
    UploadStateError,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_STAGING_LIMIT,
)

__all__ = [
    "ObjectStore",
    "UploadSession",
    "ObjectNotFoundError",
    "UploadStateError",
    "DEFAULT_CHUNK_SIZE",
    "DEFAULT_STAGING_LIMIT",
]
