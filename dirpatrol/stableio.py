"""Stable, bounded-memory reads for live directories.

An object is accepted only when its inode metadata is unchanged before and
after the read and the path still resolves to that same inode.  Otherwise the
observation is retried or deferred; transient bytes are never reported as a
corruption.
"""

from __future__ import annotations

import hashlib
import os
import stat
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator

from .errors import UnsupportedEntryError
from .model import Entry, Fingerprint, Kind

DIGEST_ALGORITHM = "sha256"
DIGEST_SIZE = hashlib.sha256().digest_size
DEFAULT_CHUNK_SIZE = 8 * 1024 * 1024


class _UnstableRead(Exception):
    """The opened object changed or the path was atomically replaced."""


class _ForegroundActive(Exception):
    """The inspector should leave the current object for a later pass."""


@dataclass(frozen=True, slots=True)
class ReadResult:
    entry: Entry
    fingerprint: Fingerprint
    bytes_read: int


class ForegroundGate:
    """Optional cooperative gate around online requests.

    Callers wrap latency-sensitive work in ``activity()``.  A background scan
    checks the gate between fixed-size chunks and waits for a quiet period.
    If online work does not become quiet within ``max_defer_seconds``, the
    current object is deferred rather than competing indefinitely.
    """

    def __init__(
        self,
        quiet_period: float = 0.25,
        max_defer_seconds: float = 2.0,
        poll_seconds: float = 0.02,
    ) -> None:
        self.quiet_period = max(0.0, quiet_period)
        self.max_defer_seconds = max(0.0, max_defer_seconds)
        self.poll_seconds = max(0.001, poll_seconds)
        self._lock = threading.Condition()
        self._active = 0
        self._last_active = time.monotonic() - self.quiet_period
        self._tripped = False

    @contextmanager
    def activity(self) -> Iterator[None]:
        """Mark a foreground operation as active."""

        with self._lock:
            self._active += 1
            self._last_active = time.monotonic()
            self._lock.notify_all()
        try:
            yield
        finally:
            with self._lock:
                self._active -= 1
                self._last_active = time.monotonic()
                self._lock.notify_all()

    @property
    def active(self) -> bool:
        with self._lock:
            return self._active > 0

    def _is_quiet(self) -> bool:
        return self._active == 0 and (
            time.monotonic() - self._last_active >= self.quiet_period
        )

    def checkpoint(self) -> None:
        """Wait for a quiet window or ask the caller to defer the object."""

        with self._lock:
            if self._is_quiet():
                self._tripped = False
                return
            if self._tripped:
                raise _ForegroundActive
            deadline = time.monotonic() + self.max_defer_seconds
            while not self._is_quiet():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._tripped = True
                    raise _ForegroundActive
                self._lock.wait(min(self.poll_seconds, remaining))


def _same_directory_entry(path: str, fingerprint: Fingerprint) -> bool:
    try:
        current = os.stat(path, follow_symlinks=False)
    except OSError:
        return False
    return (
        stat.S_ISREG(current.st_mode)
        and Fingerprint.from_stat(current).same_object(fingerprint)
    )


def _read_regular_once(
    path: str,
    relative_path: str,
    chunk_size: int,
    gate: ForegroundGate | None,
) -> ReadResult:
    flags = os.O_RDONLY
    flags |= getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        # ELOOP means the path changed into a symlink between lstat and open.
        if exc.errno == getattr(os, "ELOOP", -1):
            raise _UnstableRead from exc
        raise

    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise _UnstableRead
        before_fp = Fingerprint.from_stat(before)
        digest = hashlib.new(DIGEST_ALGORITHM)
        total = 0
        allocation = min(chunk_size, max(before.st_size, 64 * 1024))
        view = memoryview(bytearray(allocation))
        while True:
            count = os.readv(fd, [view])
            if not count:
                break
            total += count
            digest.update(view[:count])
            if gate is not None:
                gate.checkpoint()
        after_fp = Fingerprint.from_stat(os.fstat(fd))
        if not before_fp.same_object(after_fp) or total != after_fp.size:
            raise _UnstableRead
        if not _same_directory_entry(path, after_fp):
            raise _UnstableRead
        entry = Entry(
            path=relative_path,
            kind=Kind.FILE,
            size=total,
            digest=digest.digest(),
        )
        return ReadResult(entry=entry, fingerprint=after_fp, bytes_read=total)
    finally:
        os.close(fd)


def _read_symlink_once(path: str, relative_path: str) -> Entry:
    try:
        before = os.lstat(path)
    except OSError as exc:
        raise _UnstableRead from exc
    if not stat.S_ISLNK(before.st_mode):
        raise _UnstableRead
    try:
        target = os.readlink(path)
    except OSError as exc:
        raise _UnstableRead from exc
    try:
        after = os.lstat(path)
    except OSError as exc:
        raise _UnstableRead from exc
    fingerprint = Fingerprint.from_stat(before)
    if not fingerprint.same_object(Fingerprint.from_stat(after)):
        raise _UnstableRead
    encoded = os.fsencode(target)
    return Entry(
        path=relative_path,
        kind=Kind.SYMLINK,
        size=len(encoded),
        digest=hashlib.sha256(encoded).digest(),
        target=target,
    )


def observe_path(
    absolute_path: str,
    relative_path: str,
    *,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    max_attempts: int = 3,
    retry_delay: float = 0.02,
    gate: ForegroundGate | None = None,
) -> ReadResult | None:
    """Observe one path, returning ``None`` when it must be deferred.

    Directories and symlinks are cheap metadata records.  Regular files are
    hashed completely.  Unsupported special files raise instead of being
    silently accepted, because that would create a false-negative path.
    """

    try:
        initial = os.lstat(absolute_path)
    except OSError:
        return None
    mode = initial.st_mode

    if stat.S_ISDIR(mode):
        return ReadResult(
            entry=Entry(relative_path, Kind.DIRECTORY, None, None),
            fingerprint=Fingerprint.from_stat(initial),
            bytes_read=0,
        )
    if stat.S_ISLNK(mode):
        for attempt in range(max_attempts):
            try:
                entry = _read_symlink_once(absolute_path, relative_path)
                return ReadResult(entry, Fingerprint.from_stat(initial), 0)
            except _UnstableRead:
                if attempt + 1 == max_attempts:
                    return None
                time.sleep(retry_delay)
        return None
    if not stat.S_ISREG(mode):
        raise UnsupportedEntryError(
            f"{relative_path!r} is not a regular file, directory, or symlink"
        )

    for attempt in range(max_attempts):
        try:
            return _read_regular_once(
                absolute_path, relative_path, chunk_size, gate
            )
        except _ForegroundActive:
            return None
        except (_UnstableRead, FileNotFoundError):
            if attempt + 1 == max_attempts:
                return None
            time.sleep(retry_delay)
    return None

