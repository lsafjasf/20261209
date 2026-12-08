"""Statistics and reports returned by repository operations."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path


def directory_size(path: str | Path) -> int:
    """Return the sum of regular-file sizes below ``path``."""
    root = Path(path)
    total = 0
    if not root.exists():
        return 0
    for child in root.rglob("*"):
        try:
            if child.is_file() and not child.is_symlink():
                total += child.stat().st_size
        except FileNotFoundError:
            continue
    return total


@dataclass(slots=True)
class RepositoryStats:
    """Point-in-time capacity and deduplication counters."""

    root: str
    backup_count: int = 0
    file_count: int = 0
    logical_bytes: int = 0
    chunk_file_count: int = 0
    chunk_store_bytes: int = 0
    live_chunk_count: int = 0
    live_bytes: int = 0
    manifest_bytes: int = 0
    trash_bytes: int = 0
    temp_bytes: int = 0
    lock_bytes: int = 0
    other_bytes: int = 0
    garbage_chunk_bytes: int = 0
    garbage_chunk_count: int = 0

    @property
    def physical_bytes(self) -> int:
        return (
            self.chunk_store_bytes
            + self.manifest_bytes
            + self.trash_bytes
            + self.temp_bytes
            + self.lock_bytes
            + self.other_bytes
        )

    @property
    def wasted_bytes(self) -> int:
        """Bytes that are not reachable from an active backup."""
        return self.garbage_chunk_bytes + self.trash_bytes + self.temp_bytes

    @property
    def data_waste_ratio(self) -> float:
        if self.chunk_store_bytes == 0:
            return 0.0
        return self.garbage_chunk_bytes / self.chunk_store_bytes

    @property
    def waste_ratio(self) -> float:
        if self.physical_bytes == 0:
            return 0.0
        return self.wasted_bytes / self.physical_bytes

    @property
    def dedup_ratio(self) -> float:
        """Logical backup bytes divided by unique live chunk bytes."""
        if self.live_bytes == 0:
            return 0.0
        return self.logical_bytes / self.live_bytes

    def growth_ratio(self, baseline_bytes: int) -> float:
        if baseline_bytes <= 0:
            return 0.0
        return (self.physical_bytes - baseline_bytes) / baseline_bytes

    def as_dict(self) -> dict[str, int | float]:
        return {
            "backup_count": self.backup_count,
            "file_count": self.file_count,
            "logical_bytes": self.logical_bytes,
            "chunk_file_count": self.chunk_file_count,
            "chunk_store_bytes": self.chunk_store_bytes,
            "live_chunk_count": self.live_chunk_count,
            "live_bytes": self.live_bytes,
            "manifest_bytes": self.manifest_bytes,
            "trash_bytes": self.trash_bytes,
            "temp_bytes": self.temp_bytes,
            "physical_bytes": self.physical_bytes,
            "garbage_chunk_count": self.garbage_chunk_count,
            "garbage_chunk_bytes": self.garbage_chunk_bytes,
            "wasted_bytes": self.wasted_bytes,
            "data_waste_ratio": round(self.data_waste_ratio, 6),
            "waste_ratio": round(self.waste_ratio, 6),
            "dedup_ratio": round(self.dedup_ratio, 6),
        }


@dataclass(slots=True)
class ReclaimReport:
    """Outcome of one full or bounded reachability sweep."""

    elapsed_seconds: float = 0.0
    scan_seconds: float = 0.0
    unlink_seconds: float = 0.0
    manifests_scanned: int = 0
    chunks_scanned: int = 0
    live_chunks: int = 0
    candidate_chunks: int = 0
    candidate_bytes: int = 0
    deleted_chunks: int = 0
    deleted_bytes: int = 0
    purged_trash_files: int = 0
    purged_temp_files: int = 0
    dry_run: bool = False
    stopped_by_limit: bool = False
    stats_before: dict[str, int | float] = field(default_factory=dict)
    stats_after: dict[str, int | float] = field(default_factory=dict)

    @property
    def throughput_bytes_per_second(self) -> float:
        denominator = max(self.elapsed_seconds, 1e-9)
        return self.deleted_bytes / denominator

    @property
    def throughput_mib_per_second(self) -> float:
        return self.throughput_bytes_per_second / (1024 * 1024)

    def as_dict(self) -> dict[str, object]:
        result = asdict(self)
        result["throughput_mib_per_second"] = round(
            self.throughput_mib_per_second, 4
        )
        return result
