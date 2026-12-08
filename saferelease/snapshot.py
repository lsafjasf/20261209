"""A pinned, consistent view of one immutable version."""

from __future__ import annotations

import fcntl
import os
from typing import Iterator

from .fsutil import safe_relpath


class Snapshot:
    """A reader holding one version open.

    The snapshot owns a directory fd for the version and a shared advisory
    lock on that version's lock file.  Reclamation must take the exclusive
    form of the same lock before deleting anything, so every file reachable
    through this snapshot remains available until :meth:`close`.
    """

    def __init__(
        self,
        version: str,
        path: str,
        dir_fd: int,
        lock_fd: int,
        *,
        tree_digest: str = "",
        total_bytes: int = 0,
        file_count: int = 0,
    ) -> None:
        self.version = version
        self.path = path
        self.tree_digest = tree_digest
        self.total_bytes = total_bytes
        self.file_count = file_count
        self._dir_fd = dir_fd
        self._lock_fd = lock_fd
        self._closed = False

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def _check(self) -> None:
        if self._closed:
            raise ValueError("snapshot is closed")

    def open(self, path: str):
        """Open one file inside the pinned version."""
        self._check()
        rel = safe_relpath(path)
        fd = os.open(rel, os.O_RDONLY, dir_fd=self._dir_fd)
        return os.fdopen(fd, "rb")

    def read(self, path: str) -> bytes:
        with self.open(path) as handle:
            return handle.read()

    def exists(self, path: str) -> bool:
        self._check()
        rel = safe_relpath(path)
        try:
            os.stat(rel, dir_fd=self._dir_fd, follow_symlinks=False)
        except FileNotFoundError:
            return False
        return True

    def stat(self, path: str) -> os.stat_result:
        self._check()
        rel = safe_relpath(path)
        return os.stat(rel, dir_fd=self._dir_fd, follow_symlinks=False)

    def listdir(self, path: str = "") -> list[str]:
        self._check()
        rel = safe_relpath(path) if path else ""
        directory = self.path if not rel else os.path.join(self.path, rel)
        return sorted(os.listdir(directory))

    def walk(self) -> Iterator[tuple[str, list[str], list[str]]]:
        """Yield ``(relative_dir, dirs, files)`` without leaving the version."""
        self._check()
        base = self.path
        for current, dirs, files in os.walk(base):
            rel = os.path.relpath(current, base)
            if rel == ".":
                rel = ""
            yield rel, sorted(dirs), sorted(files)

    def iter_files(self) -> Iterator[str]:
        for rel_dir, _, files in self.walk():
            for name in files:
                yield os.path.join(rel_dir, name) if rel_dir else name

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            os.close(self._dir_fd)
        finally:
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(self._lock_fd)
