"""Bidirectional anti-entropy with tombstone-first catch-up."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional

from .errors import ReplicaError
from .store import ReplicaStore, Record
from .throttle import RateLimiter
from .version import incoming_wins


@dataclass
class SyncStats:
    bytes_transferred: int = 0
    chunks_transferred: int = 0
    records_received: int = 0
    deletes_received: int = 0
    rounds: int = 0
    seconds: float = 0.0

    @property
    def bytes_per_second(self) -> float:
        if self.seconds <= 0:
            return 0.0
        return self.bytes_transferred / self.seconds

    def as_dict(self) -> Dict[str, object]:
        return {
            "bytes_transferred": self.bytes_transferred,
            "chunks_transferred": self.chunks_transferred,
            "records_received": self.records_received,
            "deletes_received": self.deletes_received,
            "rounds": self.rounds,
            "seconds": self.seconds,
            "bytes_per_second": self.bytes_per_second,
        }


@dataclass
class _Run:
    left: ReplicaStore
    right: ReplicaStore
    limiter: Optional[RateLimiter]
    stats: SyncStats = field(default_factory=SyncStats)

    def _copy_chunks(
        self, source: ReplicaStore, target: ReplicaStore, record: Record
    ) -> None:
        for digest in target.missing_chunks(record):
            data = source.read_chunk(digest)
            if self.limiter is not None:
                self.limiter.consume(len(data))
            target.write_chunk(data, expected_digest=digest)
            self.stats.bytes_transferred += len(data)
            self.stats.chunks_transferred += 1

    def _send(self, source: ReplicaStore, target: ReplicaStore, record: Record) -> None:
        local = target.record(record.key)
        same_mutation = local is not None and local.version.same_mutation(record.version)
        selected = local is None or (
            not same_mutation and incoming_wins(local, record)
        )
        if not record.deleted and (selected or same_mutation):
            self._copy_chunks(source, target, record)
        target.apply_record(record)
        if selected:
            self.stats.records_received += 1
            if record.deleted:
                self.stats.deletes_received += 1

    def _pair(self, left_rec: Optional[Record], right_rec: Optional[Record]) -> None:
        if left_rec is not None and right_rec is not None:
            if left_rec == right_rec:
                return
        if right_rec is not None:
            self._send(self.right, self.left, right_rec)
        if left_rec is not None:
            self._send(self.left, self.right, left_rec)

    def _reconcile(self) -> bool:
        before = (self.left.records(), self.right.records())
        left_manifest = self.left.records()
        right_manifest = self.right.records()

        all_keys = sorted(set(left_manifest) | set(right_manifest))
        tombstone_keys = [
            key
            for key in all_keys
            if (left_manifest.get(key) and left_manifest[key].deleted)
            or (right_manifest.get(key) and right_manifest[key].deleted)
        ]
        for key in tombstone_keys:
            self._pair(left_manifest.get(key), right_manifest.get(key))

        left_manifest = self.left.records()
        right_manifest = self.right.records()
        for key in all_keys:
            if key in tombstone_keys:
                continue
            self._pair(left_manifest.get(key), right_manifest.get(key))
        return before != (self.left.records(), self.right.records())

    def run(self) -> SyncStats:
        started = time.monotonic()
        converged = False
        for round_number in range(1, 5):
            self.stats.rounds = round_number
            if not self._reconcile():
                converged = True
                break
        if not converged and (self.left.records() != self.right.records()):
            raise ReplicaError("replicas did not converge after four sync rounds")
        self.stats.seconds = time.monotonic() - started
        return self.stats


class ReplicaSynchronizer:
    """Run one bidirectional catch-up session between two local replicas."""

    def __init__(
        self,
        left: ReplicaStore,
        right: ReplicaStore,
        *,
        limiter: Optional[RateLimiter] = None,
    ) -> None:
        self.left = left
        self.right = right
        self.limiter = limiter

    def sync(self) -> SyncStats:
        return _Run(self.left, self.right, self.limiter).run()


class BackgroundSynchronizer:
    """Periodically run anti-entropy without blocking foreground callers."""

    def __init__(
        self,
        synchronizer: ReplicaSynchronizer,
        *,
        interval: float = 2.0,
        on_error: Optional[Callable[[BaseException], None]] = None,
    ) -> None:
        if interval <= 0:
            raise ValueError("interval must be positive")
        self.synchronizer = synchronizer
        self.interval = interval
        self.on_error = on_error
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name="replica-sync", daemon=True)
        self._started = False
        self.last_stats: Optional[SyncStats] = None
        self.last_error: Optional[BaseException] = None

    def start(self) -> "BackgroundSynchronizer":
        if self._started:
            return self
        self._started = True
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._started:
            self._thread.join()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.last_stats = self.synchronizer.sync()
                self.last_error = None
            except BaseException as exc:  # Keep the background worker alive.
                self.last_error = exc
                if self.on_error is not None:
                    self.on_error(exc)
            self._stop.wait(self.interval)
