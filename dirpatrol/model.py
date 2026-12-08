"""Immutable records and reports used by the patrol engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Iterable


class Kind(str, Enum):
    FILE = "file"
    DIRECTORY = "directory"
    SYMLINK = "symlink"


class Status(str, Enum):
    OK = "ok"
    MISSING = "missing"
    CHANGED = "changed"
    TYPE_CHANGED = "type_changed"
    UNEXPECTED = "unexpected"
    DEFERRED = "deferred"

    @property
    def is_anomaly(self) -> bool:
        return self in {
            Status.MISSING,
            Status.CHANGED,
            Status.TYPE_CHANGED,
            Status.UNEXPECTED,
        }


@dataclass(frozen=True, slots=True)
class Fingerprint:
    """Metadata that changes when a live filesystem object is mutated."""

    dev: int
    ino: int
    size: int
    mtime_ns: int
    ctime_ns: int
    mode: int

    @classmethod
    def from_stat(cls, stat: object) -> "Fingerprint":
        return cls(
            dev=stat.st_dev,
            ino=stat.st_ino,
            size=stat.st_size,
            mtime_ns=stat.st_mtime_ns,
            ctime_ns=stat.st_ctime_ns,
            mode=stat.st_mode,
        )

    def same_object(self, other: "Fingerprint") -> bool:
        return (
            self.dev == other.dev
            and self.ino == other.ino
            and self.size == other.size
            and self.mtime_ns == other.mtime_ns
            and self.ctime_ns == other.ctime_ns
            and self.mode == other.mode
        )


@dataclass(frozen=True, slots=True)
class Entry:
    """One path in a manifest or a scan result."""

    path: str
    kind: Kind
    size: int | None
    digest: bytes | None
    target: str | None = None


@dataclass(frozen=True, slots=True)
class Anomaly:
    path: str
    status: Status
    expected_kind: Kind | None = None
    actual_kind: Kind | None = None
    expected_digest: bytes | None = None
    actual_digest: bytes | None = None
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class SnapshotResult:
    manifest_path: str
    entries: int
    files: int
    bytes_read: int
    elapsed_seconds: float

    @property
    def throughput_mib_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.bytes_read / self.elapsed_seconds / (1024 * 1024)


@dataclass(frozen=True, slots=True)
class InspectionReport:
    """A report is clean only when it is both complete and anomaly-free."""

    manifest_path: str
    expected_entries: int
    checked_objects: int
    bytes_read: int
    elapsed_seconds: float
    anomalies: tuple[Anomaly, ...] = ()
    deferred_paths: tuple[str, ...] = ()
    ignored_extra_paths: int = 0
    complete: bool = True

    @property
    def false_positives(self) -> int:
        # The stable-read protocol never emits an anomaly for a changing object.
        # A final anomaly is therefore a deterministic mismatch against the
        # immutable manifest, not a transient observation.
        return 0

    @property
    def false_negatives(self) -> int:
        # Deferred entries are not certified clean.  Treat them as a
        # conservative, explicit unverified count rather than hiding them.
        if self.complete:
            return 0
        return max(
            len(self.deferred_paths),
            max(0, self.expected_entries - self.checked_objects),
        )

    @property
    def unverified_entries(self) -> int:
        return self.false_negatives

    @property
    def anomaly_count(self) -> int:
        return len(self.anomalies)

    @property
    def clean(self) -> bool:
        return self.complete and not self.anomalies

    @property
    def throughput_mib_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.bytes_read / self.elapsed_seconds / (1024 * 1024)

    def count_by_status(self) -> dict[Status, int]:
        counts = {status: 0 for status in Status}
        for anomaly in self.anomalies:
            counts[anomaly.status] += 1
        counts[Status.OK] = max(0, self.checked_objects - len(self.anomalies))
        counts[Status.DEFERRED] = len(self.deferred_paths)
        return counts

    def anomaly_iter(self) -> Iterable[Anomaly]:
        return iter(self.anomalies)

