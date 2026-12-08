"""Versioned dependency index with fail-closed queries."""

from .errors import (
    CycleError,
    DependencyIndexError,
    EntityGone,
    EntityNotFound,
    IdentityConflict,
    IsolationTimeout,
    QueryTimeout,
    StaleIndexError,
    UnknownDependency,
)
from .index import AuditSnapshot, DependencyIndex, DeleteResult, PutResult, ReconcileResult
from .model import Change, ChangeKind, EntitySpec, EntityView, IntegrityReport
from .service import IndexService, SnapshotSource

__all__ = [
    "Change",
    "ChangeKind",
    "AuditSnapshot",
    "CycleError",
    "DeleteResult",
    "DependencyIndex",
    "DependencyIndexError",
    "EntityGone",
    "EntityNotFound",
    "EntitySpec",
    "EntityView",
    "IdentityConflict",
    "IndexService",
    "IntegrityReport",
    "IsolationTimeout",
    "PutResult",
    "QueryTimeout",
    "ReconcileResult",
    "SnapshotSource",
    "StaleIndexError",
    "UnknownDependency",
]
