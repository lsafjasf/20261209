"""Crash-consistent, point-in-time backup and restore.

The public surface is intentionally small:

    from reliable_backup import BackupRepository, MissingContentError

    repo = BackupRepository("/var/lib/backups")
    info = repo.backup("/srv/data")
    report = repo.restore(info.snapshot_time_ns, "/srv/restore")

See ``README.md`` for the durability protocol and resource budgets.
"""

from .errors import (
    BackupError,
    ContentMismatchError,
    InvalidManifestError,
    MissingContent,
    MissingContentError,
    NoBackupError,
    RecoveryTimeoutError,
    SourceChangedError,
    SpaceBudgetError,
)
from .model import BackupInfo, GcReport, RestoreReport, VerifyReport
from .repository import BackupRepository

__all__ = [
    "BackupError",
    "BackupInfo",
    "BackupRepository",
    "ContentMismatchError",
    "GcReport",
    "InvalidManifestError",
    "MissingContent",
    "MissingContentError",
    "NoBackupError",
    "RecoveryTimeoutError",
    "RestoreReport",
    "SourceChangedError",
    "SpaceBudgetError",
    "VerifyReport",
]
