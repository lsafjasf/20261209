"""Public statistics returned by :class:`tierstore.TieredStore`."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class StoreStats:
    objects: int
    hot_objects: int
    cold_objects: int
    disk_used_bytes: int
    disk_limit_bytes: int
    peak_disk_used_bytes: int
    extra_replica_bytes: int
    peak_extra_replica_bytes: int
    peak_extra_replica_ratio: float
    orphan_files: int
    reads: int
    read_errors: int
    read_retries: int
    hot_read_p99_ms: float
    migrations: int
    migration_bytes: int
    migration_deferred: int
    migration_rate_bytes_per_sec: float
    migration_slowdown: float


@dataclass(frozen=True)
class MigrationReport:
    source_tier: str
    target_tier: str
    migrated: int
    bytes_migrated: int
    deferred: int
    superseded: int
    duration_seconds: float
    complete: bool
    read_errors_during: int
    peak_extra_ratio: float


@dataclass(frozen=True)
class ConsistencyReport:
    checked: int
    inconsistent_keys: tuple[str, ...] = field(default_factory=tuple)
    missing_files: tuple[str, ...] = field(default_factory=tuple)
    digest_mismatches: tuple[str, ...] = field(default_factory=tuple)
    unexpected_files: tuple[str, ...] = field(default_factory=tuple)

    @property
    def healthy(self) -> bool:
        return not (
            self.inconsistent_keys
            or self.missing_files
            or self.digest_mismatches
            or self.unexpected_files
        )

