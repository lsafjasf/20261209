"""Content-defined deduplicated backup with isolation-safe reclamation.

The public API is intentionally small and standard-library only:

* :class:`DedupBackupRepository` stores immutable, content-addressed chunks
  and atomic backup manifests.
* Deleting a backup only removes its manifest from the active namespace.
  Shared chunks remain reachable through every other manifest.
* :meth:`DedupBackupRepository.reclaim` performs a full manifest reachability
  mark-and-sweep and unlinks only chunks that no active backup references.
"""

from .chunking import ChunkPlan, chunk_bytes, iter_chunk_plan
from .errors import (
    BackupNotFoundError,
    DedupBackupError,
    IntegrityError,
    RepositoryBusyError,
)
from .repository import DedupBackupRepository
from .stats import ReclaimReport, RepositoryStats

__all__ = [
    "BackupNotFoundError",
    "ChunkPlan",
    "DedupBackupError",
    "DedupBackupRepository",
    "IntegrityError",
    "ReclaimReport",
    "RepositoryBusyError",
    "RepositoryStats",
    "chunk_bytes",
    "iter_chunk_plan",
]

__version__ = "1.0.0"
