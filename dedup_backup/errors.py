"""Exception types for the deduplicated backup repository."""

from __future__ import annotations


class DedupBackupError(RuntimeError):
    """Base class for all repository errors."""


class BackupNotFoundError(DedupBackupError, KeyError):
    """Raised when an active backup id does not exist."""


class IntegrityError(DedupBackupError):
    """Raised when stored bytes or metadata fail validation."""


class RepositoryBusyError(DedupBackupError):
    """Raised when an operation cannot acquire the repository lock."""
