"""Immutable public result objects."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Tuple

from .errors import MissingContent


@dataclass(frozen=True)
class BackupInfo:
    backup_id: str
    snapshot_time_ns: int
    created_at_ns: int
    source_kind: str
    entry_count: int
    file_count: int
    total_bytes: int
    manifest_sha256: str


@dataclass(frozen=True)
class VerifyReport:
    backup_id: str
    snapshot_time_ns: int
    files_checked: int
    chunks_checked: int
    bytes_checked: int
    missing: Tuple[MissingContent, ...] = field(default_factory=tuple)
    elapsed_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        return not self.missing

    @property
    def missing_count(self) -> int:
        return len(self.missing)

    @property
    def affected_file_count(self) -> int:
        return len({path for item in self.missing for path in item.paths})


@dataclass(frozen=True)
class RestoreReport:
    backup_id: str
    snapshot_time_ns: int
    target_time_ns: int | None
    destination: str
    files_restored: int
    directories_restored: int
    bytes_restored: int
    elapsed_seconds: float
    diff: int = 0
    missing_reported: int = 0
    peak_buffer_bytes: int = 0
    staging_bytes: int = 0
    atomic_swap: bool = True

    @property
    def within_30_minutes(self) -> bool:
        return self.elapsed_seconds <= 30 * 60

    @property
    def exact(self) -> bool:
        return self.diff == 0 and self.missing_reported == 0


@dataclass(frozen=True)
class GcReport:
    manifests_removed: int
    chunks_removed: int
    temp_files_removed: int
    bytes_freed: int
