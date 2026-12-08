"""Exclusive single-writer lock backed by ``fcntl.flock``."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path

from .errors import WriterBusyError


class WriterLock:
    """An advisory exclusive lock on ``<directory>/writer.lock``.

    The lock is held for the lifetime of the owning ``PartitionLog``.
    A second process (or a second handle in the same process) trying to
    acquire it without blocking gets :class:`WriterBusyError`.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._handle = None

    def acquire(self) -> "WriterLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        handle = open(self.path, "a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise WriterBusyError(
                f"partition log writer lock is held by another process: {self.path}"
            ) from exc
        handle.seek(0)
        handle.truncate()
        handle.write(f"pid={os.getpid()}\n")
        handle.flush()
        try:
            os.fsync(handle.fileno())
        except OSError:
            pass
        self._handle = handle
        return self

    def release(self) -> None:
        handle = self._handle
        self._handle = None
        if handle is None:
            return
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()

    def __enter__(self) -> "WriterLock":
        return self.acquire()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()


def lock_is_held(path: str | Path) -> bool:
    """Return True if some process currently holds the writer lock."""
    path = Path(path)
    if not path.exists():
        return False
    handle = open(path, "a+")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return True
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        return False
    finally:
        handle.close()
