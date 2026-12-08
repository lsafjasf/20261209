"""Reentrant thread lock plus an advisory cross-process repository lock."""

from __future__ import annotations

import fcntl
import os
import threading
from pathlib import Path


class ReentrantRepositoryLock:
    """Serialize repository operations within one process and across processes.

    The threading lock makes nested ``with repo._lock`` blocks reentrant.
    The ``flock`` is acquired only at the outermost nesting level for that
    thread, so internal calls to other repository methods do not release the
    process-wide lock early.
    """

    def __init__(self, lock_path: str | Path) -> None:
        self.path = Path(lock_path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        self._thread_lock = threading.RLock()
        self._local = threading.local()

    def __enter__(self) -> "ReentrantRepositoryLock":
        self._thread_lock.acquire()
        depth = getattr(self._local, "depth", 0)
        if depth == 0:
            fcntl.flock(self._fd, fcntl.LOCK_EX)
        self._local.depth = depth + 1
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> bool:
        depth = max(0, getattr(self._local, "depth", 1) - 1)
        self._local.depth = depth
        if depth == 0:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            except OSError:
                pass
        self._thread_lock.release()
        return False

    def close(self) -> None:
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(self._fd)
