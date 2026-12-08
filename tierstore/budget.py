"""Hard disk accounting, including hard-linked paths and staging files."""

from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path

from .errors import DiskBudgetExceeded


@dataclass
class InodeEntry:
    size: int
    path_count: int = 1


class DiskBudget:
    """Logical byte budget with inode-aware accounting.

    Hard links add a path without consuming another inode.  This matters for
    zero-copy tier moves: the temporary destination must not be charged twice.
    Reservations cover files while they are being written and before they have
    appeared on disk.
    """

    def __init__(self, limit_bytes: int) -> None:
        if limit_bytes < 0:
            raise ValueError("disk budget must be non-negative")
        self.limit_bytes = int(limit_bytes)
        self._used = 0
        self._reserved = 0
        self.peak_used = 0
        self._paths: dict[str, tuple[tuple[int, int], int]] = {}
        self._inodes: dict[tuple[int, int], InodeEntry] = {}
        self._lock = threading.RLock()

    @property
    def used_bytes(self) -> int:
        with self._lock:
            return self._used

    @property
    def reserved_bytes(self) -> int:
        with self._lock:
            return self._reserved

    @property
    def available_bytes(self) -> int:
        with self._lock:
            return self.limit_bytes - self._used - self._reserved

    def _record_peak_locked(self) -> None:
        total = self._used + self._reserved
        if total > self.peak_used:
            self.peak_used = total

    def reserve(self, amount: int) -> None:
        amount = int(amount)
        if amount < 0:
            raise ValueError("reservation must be non-negative")
        with self._lock:
            if self._used + self._reserved + amount > self.limit_bytes:
                raise DiskBudgetExceeded(
                    f"disk budget exceeded: used={self._used}, "
                    f"reserved={self._reserved}, requested={amount}, "
                    f"limit={self.limit_bytes}"
                )
            self._reserved += amount
            self._record_peak_locked()

    def release(self, amount: int) -> None:
        amount = int(amount)
        if amount < 0:
            raise ValueError("reservation must be non-negative")
        with self._lock:
            self._reserved -= amount
            if self._reserved < 0:
                self._reserved = 0
                raise RuntimeError("disk reservation underflow")

    def track(self, path: str | os.PathLike[str]) -> int:
        """Account for a path that now exists.

        Returns the number of newly consumed bytes.  A second path to the same
        inode consumes zero additional bytes.
        """
        path_key = os.path.abspath(os.fspath(path))
        stat = os.stat(path_key)
        inode_key = (stat.st_dev, stat.st_ino)
        with self._lock:
            if path_key in self._paths:
                raise RuntimeError(f"path already tracked: {path_key}")
            entry = self._inodes.get(inode_key)
            new_bytes = 0
            if entry is None:
                entry = InodeEntry(size=int(stat.st_size), path_count=0)
                self._inodes[inode_key] = entry
                new_bytes = entry.size
                self._used += new_bytes
            entry.path_count += 1
            self._paths[path_key] = (inode_key, int(stat.st_size))
            self._record_peak_locked()
            return new_bytes

    def commit_reserved(self, path: str | os.PathLike[str], amount: int) -> int:
        """Account a newly-written path that was covered by a reservation."""
        amount = int(amount)
        path_key = os.path.abspath(os.fspath(path))
        stat = os.stat(path_key)
        inode_key = (stat.st_dev, stat.st_ino)
        with self._lock:
            if path_key in self._paths:
                raise RuntimeError(f"path already tracked: {path_key}")
            self._reserved -= amount
            if self._reserved < 0:
                self._reserved = 0
                raise RuntimeError("disk reservation underflow")
            entry = self._inodes.get(inode_key)
            new_bytes = 0
            if entry is None:
                entry = InodeEntry(size=int(stat.st_size), path_count=0)
                self._inodes[inode_key] = entry
                new_bytes = entry.size
                self._used += new_bytes
            entry.path_count += 1
            self._paths[path_key] = (inode_key, int(stat.st_size))
            self._record_peak_locked()
            return new_bytes

    def untrack(self, path: str | os.PathLike[str]) -> int:
        """Remove a tracked path, freeing bytes only for the last hard link."""
        path_key = os.path.abspath(os.fspath(path))
        with self._lock:
            tracked = self._paths.pop(path_key, None)
            if tracked is None:
                return 0
            inode_key, _ = tracked
            entry = self._inodes.get(inode_key)
            if entry is None:
                raise RuntimeError("tracked inode is missing from budget")
            entry.path_count -= 1
            if entry.path_count <= 0:
                freed = entry.size
                del self._inodes[inode_key]
                self._used -= freed
                if self._used < 0:
                    self._used = 0
                    raise RuntimeError("disk usage underflow")
                return freed
            return 0

    def move(self, old_path: str | os.PathLike[str], new_path: str | os.PathLike[str]) -> None:
        """Update tracking after an atomic rename of the same inode."""
        old_key = os.path.abspath(os.fspath(old_path))
        new_key = os.path.abspath(os.fspath(new_path))
        with self._lock:
            tracked = self._paths.pop(old_key)
            if new_key in self._paths:
                raise RuntimeError(f"destination already tracked: {new_key}")
            self._paths[new_key] = tracked

    def replace(
        self,
        temp_path: str | os.PathLike[str],
        final_path: str | os.PathLike[str],
    ) -> None:
        """Account for ``os.replace(temp_path, final_path)``."""
        temp_key = os.path.abspath(os.fspath(temp_path))
        final_key = os.path.abspath(os.fspath(final_path))
        with self._lock:
            temp_tracked = self._paths.pop(temp_key, None)
            old_tracked = self._paths.pop(final_key, None)
            if temp_tracked is None:
                raise RuntimeError("replacement temp file was not tracked")
            for tracked in (temp_tracked, old_tracked):
                if tracked is None:
                    continue
                inode_key, _ = tracked
                entry = self._inodes.get(inode_key)
                if entry is not None:
                    entry.path_count -= 1
                    if entry.path_count <= 0:
                        self._used -= entry.size
                        del self._inodes[inode_key]
            stat = os.stat(final_key)
            inode_key = (stat.st_dev, stat.st_ino)
            entry = self._inodes.get(inode_key)
            if entry is None:
                entry = InodeEntry(size=int(stat.st_size), path_count=0)
                self._inodes[inode_key] = entry
                self._used += entry.size
            entry.path_count += 1
            self._paths[final_key] = (inode_key, int(stat.st_size))
            if self._used < 0:
                self._used = 0
                raise RuntimeError("disk usage underflow")

    def scan(self, root: str | os.PathLike[str]) -> None:
        """Reconcile accounting with all regular files under ``root``."""
        root_path = Path(root)
        with self._lock:
            self._paths.clear()
            self._inodes.clear()
            self._used = 0
            self._reserved = 0
            for path in root_path.rglob("*"):
                try:
                    stat = path.stat()
                except FileNotFoundError:
                    continue
                if not path.is_file() or stat.st_nlink == 0:
                    continue
                inode_key = (stat.st_dev, stat.st_ino)
                entry = self._inodes.get(inode_key)
                if entry is None:
                    entry = InodeEntry(size=int(stat.st_size), path_count=0)
                    self._inodes[inode_key] = entry
                    self._used += entry.size
                entry.path_count += 1
                self._paths[os.path.abspath(path)] = (inode_key, int(stat.st_size))
            if self._used > self.limit_bytes:
                raise DiskBudgetExceeded(
                    f"existing store uses {self._used} bytes, "
                    f"above the {self.limit_bytes}-byte budget"
                )
            self.peak_used = self._used

    def assert_within_budget(self) -> None:
        with self._lock:
            if self._used + self._reserved > self.limit_bytes:
                raise DiskBudgetExceeded("disk budget invariant violated")


class ExtraReplicaBudget:
    """Limit transient duplicate bytes to a fraction of the live dataset."""

    def __init__(self, ratio: float) -> None:
        if not 0.0 <= ratio <= 1.0:
            raise ValueError("extra replica ratio must be in [0, 1]")
        self.ratio = float(ratio)
        self._current = 0
        self._reserved = 0
        self.peak_bytes = 0
        self.peak_ratio = 0.0
        self._lock = threading.RLock()

    @property
    def current_bytes(self) -> int:
        with self._lock:
            return self._current + self._reserved

    def limit_for(self, dataset_bytes: int) -> int:
        return int(dataset_bytes * self.ratio)

    def try_reserve(self, amount: int, dataset_bytes: int) -> bool:
        amount = int(amount)
        limit = self.limit_for(dataset_bytes)
        with self._lock:
            if self._current + self._reserved + amount > limit:
                return False
            self._reserved += amount
            total = self._current + self._reserved
            self.peak_bytes = max(self.peak_bytes, total)
            if dataset_bytes > 0:
                self.peak_ratio = max(self.peak_ratio, total / dataset_bytes)
            return True

    def commit(self, amount: int) -> None:
        amount = int(amount)
        with self._lock:
            self._reserved -= amount
            if self._reserved < 0:
                self._reserved = 0
                raise RuntimeError("extra replica reservation underflow")
            self._current += amount

    def release(self, amount: int) -> None:
        amount = int(amount)
        with self._lock:
            self._current -= amount
            if self._current < 0:
                self._current = 0
                raise RuntimeError("extra replica accounting underflow")

    def drop_reservation(self, amount: int) -> None:
        amount = int(amount)
        with self._lock:
            self._reserved -= amount
            if self._reserved < 0:
                self._reserved = 0
                raise RuntimeError("extra replica reservation underflow")

