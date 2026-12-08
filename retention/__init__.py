"""Retention-policy cleanup with protected-object safety.

Public surface:

- :class:`~retention.policy.RetentionPolicy`  policy definition + versioning
- :class:`~retention.store.ObjectStore`      object catalog, protection, tombstones
- :class:`~retention.engine.RetentionEngine` scoped, version-aware cleanup jobs
"""

from .policy import PolicyRegistry, RetentionPolicy
from .store import (
    ObjectStore,
    ObjectRecord,
    ObjectState,
    ProtectedDeletionError,
)
from .engine import CleanupJob, JobState, RetentionEngine

__all__ = [
    "RetentionPolicy",
    "PolicyRegistry",
    "ObjectStore",
    "ObjectRecord",
    "ObjectState",
    "ProtectedDeletionError",
    "CleanupJob",
    "JobState",
    "RetentionEngine",
]
