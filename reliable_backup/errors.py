"""Exceptions and lossless missing-content reporting."""

from __future__ import annotations

from dataclasses import dataclass


class BackupError(RuntimeError):
    """Base class for all repository failures."""


class SourceChangedError(BackupError):
    """The source changed while a point-in-time backup was being captured."""


class InvalidManifestError(BackupError):
    """A committed manifest is truncated, malformed, or fails its checksum."""


class NoBackupError(BackupError):
    """No committed snapshot exists at or before the requested target time."""


class ContentMismatchError(BackupError):
    """Restored bytes do not match the manifest."""


class SpaceBudgetError(BackupError):
    """An operation would exceed a configured disk-space budget."""


class RecoveryTimeoutError(BackupError):
    """Point-in-time recovery exceeded its wall-clock deadline."""


@dataclass(frozen=True)
class MissingContent:
    """One unavailable chunk, with every logical path that depends on it."""

    chunk_sha256: str
    expected_size: int
    paths: tuple[str, ...]
    reason: str

    @property
    def storage_key(self) -> str:
        return f"chunks/{self.chunk_sha256}"


class MissingContentError(BackupError):
    """Raised before restore when any content is unavailable.

    ``items`` is the complete set of distinct affected chunks.  The error is
    deliberately raised after a full inspection pass, not at the first failure.
    """

    def __init__(self, backup_id: str, items: list[MissingContent]):
        self.backup_id = backup_id
        self.items = tuple(items)
        self.missing_chunks = tuple(item.chunk_sha256 for item in self.items)
        self.missing_files = tuple(
            sorted({path for item in self.items for path in item.paths})
        )
        reasons = ", ".join(
            f"{item.chunk_sha256[:12]} ({item.reason})" for item in self.items
        )
        super().__init__(
            f"backup {backup_id!r} is incomplete: "
            f"{len(self.items)} unavailable chunk(s), "
            f"{len(self.missing_files)} affected path(s): {reasons}"
        )

    @property
    def missing_count(self) -> int:
        return len(self.items)

    @property
    def affected_file_count(self) -> int:
        return len(self.missing_files)
