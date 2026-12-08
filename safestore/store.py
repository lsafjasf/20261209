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
"""

from __future__ import annotations

import os
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass


class NotFoundError(KeyError):
    """Raised when reading a key that is absent or already deleted."""


class CapacityError(RuntimeError):
    """Raised when a put cannot fit within the high watermark in time."""


@dataclass
class StoreStats:
    puts: int = 0
    reads: int = 0
    deletes: int = 0
    reclaimed_objects: int = 0
    reclaimed_bytes: int = 0
    mis_deletions: int = 0
    capacity_waits: int = 0


@dataclass
class _Entry:
    key: str
    path: str
    size: int
    version: int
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
    ) -> None:
        self.root = root
        self.grace_period = grace_period
        self.sweep_interval = sweep_interval
        self.high_watermark = high_watermark
        self.put_timeout = put_timeout
        os.makedirs(root, exist_ok=True)

        self._cond = threading.Condition(threading.RLock())
        self._visible: dict[str, _Entry] = {}
        self._limbo: list[_Entry] = []
        self._live_bytes = 0
        self._limbo_bytes = 0
        self._reserved_bytes = 0
        self._version = 0
        self.stats = StoreStats()

        self._stop = threading.Event()
        self._cleaner = threading.Thread(
            target=self._cleaner_loop, name="safestore-cleaner", daemon=True
        )
        self._cleaner.start()

    # ---------------- read path (latency critical) ----------------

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
        with self.lease(key) as path:
            try:
                with open(path, "rb") as handle:
                    data = handle.read()
            except FileNotFoundError:
                # A pinned file was unlinked: the safety invariant broke.
                with self._cond:
                    self.stats.mis_deletions += 1
                raise
        with self._cond:
            self.stats.reads += 1
        return data

    # ---------------- write / delete path ----------------

    def put(self, key: str, data: bytes) -> None:
        size = len(data)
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
        entry = _Entry(key=key, path=path, size=size, version=version)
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
        for entry in ready:
            try:
                os.unlink(entry.path)
            except FileNotFoundError:
                pass
            reclaimed += entry.size
        with self._cond:
            self._limbo_bytes -= reclaimed
            self.stats.reclaimed_objects += len(ready)
            self.stats.reclaimed_bytes += reclaimed
            self._cond.notify_all()
        return len(ready)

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
                total += os.path.getsize(os.path.join(self.root, name))
        return total

    def close(self) -> None:
        self._stop.set()
        self._cleaner.join(timeout=2.0)

    def __enter__(self) -> "ObjectStore":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
