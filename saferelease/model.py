"""Small, immutable result objects."""

from __future__ import annotations

from dataclasses import dataclass, field, replace


@dataclass(frozen=True)
class ReleaseInfo:
    """Metadata for one complete version."""

    version: str
    seq: int
    created: float
    tree_digest: str
    total_bytes: int
    file_count: int
    switch_seconds: float = 0.0
    prepare_seconds: float = 0.0
    available: bool = True

    @classmethod
    def from_record(cls, record: dict, **extra: float) -> "ReleaseInfo":
        return cls(
            version=record["version"],
            seq=record["seq"],
            created=record["created"],
            tree_digest=record["tree_digest"],
            total_bytes=record["total_bytes"],
            file_count=record["file_count"],
            **extra,
        )

    def with_availability(self, available: bool) -> "ReleaseInfo":
        return replace(self, available=available)


@dataclass
class GCStats:
    """Result of one reclamation pass."""

    removed_versions: int = 0
    removed_manifests: int = 0
    removed_blobs: int = 0
    freed_bytes: int = 0
    skipped_pinned: int = 0


@dataclass
class DiskStats:
    """Physical disk accounting.

    ``total_allocated`` counts every inode once, so hard links between a
    version tree and the blob store are not double counted.  ``extra_bytes``
    is the part of that total which is not reachable from the current version.
    """

    total_allocated: int = 0
    current_allocated: int = 0
    extra_bytes: int = 0
    current_logical_bytes: int = 0
    extra_ratio: float = 0.0
