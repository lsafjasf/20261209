"""Object store with safe deferred reclamation.

Reclamation protocol (RCU-style, three states per object version):

  LIVE       reachable from the visible index; readers may pin it.
  TOMBSTONED removed from the visible index by delete()/overwrite;
             existing pins drain to zero, no new pins can attach.
  RETIRED    pins == 0 and tombstone age >= grace period; the cleaner
             has removed it from limbo and unlinks the file.

Safety argument: a reader pins an entry while holding the store lock
and only for entries still in the visible index.  The cleaner unlinks
a file only after the entry left the visible index *and* its pin
count reached zero.  Both decisions happen under the same lock, so a
pinned file can never be unlinked.

Read hardening: ``read`` validates each attempt against the entry's
size and SHA-256 digest, so an external truncate or in-place overwrite
can never surface as mixed content; torn attempts retry inside a
bounded budget against a freshly resolved index entry.  Every read
handle is opened with close-on-exec and closed deterministically, while
a semaphore caps how many backing files are open at once, keeping
deleted-but-open descriptors at zero.
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass


def _open_binary(path: str):
    """Open a blob for reading with close-on-exec set.

    ``O_CLOEXEC`` keeps read descriptors out of any child process spawned
    by the embedding application, so an unlinked blob can never survive as
    a zombie handle across an ``exec``.  The indirection also lets tests
    park readers while their backing handle is open.
    """
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0)
    return os.fdopen(os.open(path, flags), "rb", closefd=True)


class NotFoundError(KeyError):
    """Raised when reading a key that is absent or already deleted."""


class CapacityError(RuntimeError):
    """Raised when a put cannot fit within the high watermark in time."""


class TornReadError(OSError):
    """Raised when a file changed underneath a read and retries were spent.

    This means the backing file was truncated, overwritten in place, or
    removed by a writer outside the store protocol while a read was in
    flight, and no complete version became available inside the read
    retry budget.  The exception is an :class:`OSError` subclass so callers
    handling plain I/O failures catch it as well.
    """


@dataclass
class StoreStats:
    puts: int = 0
    reads: int = 0
    deletes: int = 0
    reclaimed_objects: int = 0
    reclaimed_bytes: int = 0
    mis_deletions: int = 0
    capacity_waits: int = 0
    read_retries: int = 0
    torn_reads: int = 0


@dataclass
class _Entry:
    key: str
    path: str
    size: int
    version: int
    digest: str
    pins: int = 0
    tombstoned_at: float | None = None
    retired: bool = False

    @property
    def tombstoned(self) -> bool:
        return self.tombstoned_at is not None


class ObjectStore:
    def __init__(
        self,
        root: str,
        grace_period: float = 0.05,
        sweep_interval: float = 0.01,
        high_watermark: int | None = None,
        put_timeout: float = 5.0,
        read_retry_budget: float = 0.1,
        read_retry_interval: float = 0.002,
        max_in_flight_reads: int = 16,
    ) -> None:
        self.root = root
        self.grace_period = grace_period
        self.sweep_interval = sweep_interval
        self.high_watermark = high_watermark
        self.put_timeout = put_timeout
        self.read_retry_budget = read_retry_budget
        self.read_retry_interval = read_retry_interval
        self.max_in_flight_reads = max_in_flight_reads
        os.makedirs(root, exist_ok=True)

        self._cond = threading.Condition(threading.RLock())
        self._visible: dict[str, _Entry] = {}
        self._limbo: list[_Entry] = []
        self._live_bytes = 0
        self._limbo_bytes = 0
        self._reserved_bytes = 0
        self._version = 0
        self.stats = StoreStats()
        self._read_slots = threading.BoundedSemaphore(max_in_flight_reads)

        self._stop = threading.Event()
        self._cleaner = threading.Thread(
            target=self._cleaner_loop, name="safestore-cleaner", daemon=True
        )
        self._cleaner.start()

    # ---------------- read path (latency critical) ----------------

    def _lookup_locked(self, key: str) -> _Entry | None:
        return self._visible.get(key)

    @staticmethod
    def _read_whole_file(path: str, expected_size: int, expected_digest: str) -> bytes:
        """Read one complete file version without ever holding a stale FD.

        The handle is always closed (even on error), so a deleted or
        replaced file cannot leave an open descriptor behind.  The data is
        checked against the indexed size and content digest: a shorter read
        means the file was truncated mid-read, a longer read means it grew
        under us, and a digest mismatch means the bytes were overwritten in
        place while the read was in flight.  Every case is reported as
        :class:`TornReadError` for the caller to retry against a fresh
        version instead of returning half-new/half-old content.
        """
        handle = _open_binary(path)
        try:
            data = handle.read()
        finally:
            handle.close()
        if len(data) != expected_size or hashlib.sha256(data).hexdigest() != expected_digest:
            raise TornReadError(
                f"torn read of {path}: got {len(data)} bytes, "
                f"expected {expected_size}"
            )
        return data

    @contextmanager
    def lease(self, key: str):
        """Pin the current version of ``key`` for the duration of a read.

        While the lease is held the cleaner cannot unlink the file,
        even if the key is deleted or overwritten concurrently.
        """
        with self._cond:
            entry = self._visible.get(key)
            if entry is None:
                raise NotFoundError(key)
            entry.pins += 1
        try:
            yield entry.path
        finally:
            with self._cond:
                entry.pins -= 1
                if entry.pins == 0:
                    self._cond.notify_all()

    def read(self, key: str) -> bytes:
        """Return a complete, internally consistent version of ``key``.

        Lookup and pinning stay under the store lock, so a version reachable
        from the visible index cannot be reclaimed while its data is read.
        If an external actor truncates, replaces in place, or unlinks the
        backing file, the failed attempt is retried against whatever version
        is currently visible until the read retry budget (100 ms by default)
        expires; a missing key still fails fast with :class:`NotFoundError`
        so the error path never waits out the budget.
        """
        deadline = time.monotonic() + self.read_retry_budget
        attempts = 0
        entry = None
        while True:
            # Bound the number of concurrently open backing files; combined
            # with deterministic close() this caps deleted-but-open handles.
            self._read_slots.acquire()
            try:
                with self._cond:
                    # Re-resolve the index on every attempt: if the backing
                    # file was removed/replaced externally, a newer store
                    # version may already be visible and immediately readable.
                    current = self._lookup_locked(key)
                    if current is not None:
                        entry = current
                    if entry is None:
                        # Key is genuinely gone: fail immediately instead of
                        # burning the retry budget (error tail latency).
                        self.stats.reads += 1
                        raise NotFoundError(key)
                    entry.pins += 1
                try:
                    try:
                        data = self._read_whole_file(
                            entry.path, entry.size, entry.digest
                        )
                    except FileNotFoundError:
                        # Unlink came from outside the store protocol; the
                        # cleaner can never unlink a pinned entry, so this is
                        # a transient external race, not a mis-deletion.
                        pass
                    except TornReadError:
                        pass
                    else:
                        self.stats.reads += 1
                        return data
                finally:
                    with self._cond:
                        entry.pins -= 1
                        if entry.pins == 0:
                            self._cond.notify_all()
                        entry = None
            finally:
                self._read_slots.release()

            attempts += 1
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                with self._cond:
                    self.stats.reads += 1
                    self.stats.torn_reads += 1
                raise TornReadError(
                    f"no complete version of {key!r} became available "
                    f"within {self.read_retry_budget * 1e3:.0f} ms "
                    f"after {attempts} attempt(s)"
                )
            with self._cond:
                self.stats.read_retries += 1
            time.sleep(min(self.read_retry_interval, remaining))

    # ---------------- write / delete path ----------------

    def put(self, key: str, data: bytes) -> None:
        size = len(data)
        digest = hashlib.sha256(data).hexdigest()
        self._reserve_capacity(size)
        with self._cond:
            self._version += 1
            version = self._version
            path = os.path.join(self.root, f"obj-{version:020d}.blob")
        tmp_path = path + f".tmp-{threading.get_ident()}"
        try:
            with open(tmp_path, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
        except BaseException:
            with self._cond:
                self._reserved_bytes -= size
                self._cond.notify_all()
            raise
        entry = _Entry(
            key=key, path=path, size=size, version=version, digest=digest
        )
        with self._cond:
            self._reserved_bytes -= size
            old = self._visible.get(key)
            if old is not None:
                self._tombstone_locked(old)
            self._visible[key] = entry
            self._live_bytes += size
            self.stats.puts += 1

    def delete(self, key: str) -> bool:
        with self._cond:
            entry = self._visible.pop(key, None)
            if entry is None:
                return False
            self._tombstone_locked(entry)
            self.stats.deletes += 1
            return True

    def _tombstone_locked(self, entry: _Entry) -> None:
        entry.tombstoned_at = time.monotonic()
        self._live_bytes -= entry.size
        self._limbo_bytes += entry.size
        self._limbo.append(entry)

    # ---------------- background cleaner ----------------

    def _cleaner_loop(self) -> None:
        while not self._stop.is_set():
            self.sweep_once()
            self._stop.wait(self.sweep_interval)

    def sweep_once(self) -> int:
        """Reclaim every tombstoned, unpinned, grace-expired entry.

        Selection happens under the lock; unlinking happens outside it
        so slow filesystems never block the read path.
        """
        now = time.monotonic()
        with self._cond:
            ready = [
                entry
                for entry in self._limbo
                if entry.pins == 0
                and now - entry.tombstoned_at >= self.grace_period
            ]
            if not ready:
                return 0
            ready_ids = {id(entry) for entry in ready}
            self._limbo = [
                entry
                for entry in self._limbo
                if id(entry) not in ready_ids
            ]
            for entry in ready:
                entry.retired = True
        reclaimed = 0
        reclaimed_count = 0
        for entry in ready:
            try:
                os.unlink(entry.path)
            except FileNotFoundError:
                pass
            except OSError:
                # A transient filesystem error must not kill the cleaner
                # thread; the entry is retried on the next sweep.
                with self._cond:
                    entry.retired = False
                    entry.tombstoned_at = time.monotonic()
                    self._limbo.append(entry)
                    self._limbo_bytes += entry.size
                continue
            reclaimed += entry.size
            reclaimed_count += 1
        with self._cond:
            self._limbo_bytes -= reclaimed
            self.stats.reclaimed_objects += reclaimed_count
            self.stats.reclaimed_bytes += reclaimed
            self._cond.notify_all()
        return reclaimed_count

    # ---------------- capacity backpressure ----------------

    def _reserve_capacity(self, size: int) -> None:
        if self.high_watermark is None:
            return
        deadline = time.monotonic() + self.put_timeout
        with self._cond:
            while (
                self._live_bytes
                + self._limbo_bytes
                + self._reserved_bytes
                + size
                > self.high_watermark
            ):
                self.stats.capacity_waits += 1
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise CapacityError(
                        f"store full: {self.total_bytes} bytes used, "
                        f"high watermark {self.high_watermark}"
                    )
                self._cond.wait(timeout=min(remaining, self.sweep_interval))
            self._reserved_bytes += size

    # ---------------- observability / lifecycle ----------------

    @property
    def total_bytes(self) -> int:
        with self._cond:
            return self._live_bytes + self._limbo_bytes

    @property
    def live_bytes(self) -> int:
        with self._cond:
            return self._live_bytes

    @property
    def limbo_bytes(self) -> int:
        with self._cond:
            return self._limbo_bytes

    def disk_bytes(self) -> int:
        total = 0
        for name in os.listdir(self.root):
            if name.endswith(".blob"):
                try:
                    total += os.path.getsize(os.path.join(self.root, name))
                except FileNotFoundError:
                    continue
        return total

    @staticmethod
    def open_deleted_handles() -> int:
        """Count this process's open descriptors pointing at unlinked files.

        Linux keeps an unlinked-but-open file alive and marks the symlink
        target in ``/proc/self/fd`` with ``(deleted)``.  The store closes
        every read handle in a ``finally`` block, so the value stays at zero
        for all store-managed reads regardless of churn.
        """
        total = 0
        fd_root = "/proc/self/fd"
        try:
            names = os.listdir(fd_root)
        except OSError:
            return 0
        for name in names:
            try:
                target = os.readlink(os.path.join(fd_root, name))
            except OSError:
                continue
            if target.rstrip().endswith("(deleted)"):
                total += 1
        return total

    def close(self) -> None:
        self._stop.set()
        self._cleaner.join(timeout=2.0)

    def __enter__(self) -> "ObjectStore":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
