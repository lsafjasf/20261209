"""Sharded key/value storage engine.

The engine is the source of truth.  Writes land in shard-local maps under
fine-grained locks, so a snapshot of one shard only stalls the writers that
target that shard; every other shard keeps accepting writes.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from enum import Enum


class WriteOutcome(Enum):
    OK = "ok"
    RETRIED = "retried"
    FAILED = "failed"


@dataclass(frozen=True)
class Record:
    seq: int
    key: str
    value: bytes | None  # None means the key was deleted.


class TransientWriteError(RuntimeError):
    """Injectable, retryable failure (disk hiccup, WAL flush timeout, ...)."""


class _Shard:
    __slots__ = ("lock", "data", "tombstones")

    def __init__(self):
        self.lock = threading.Lock()
        self.data: dict[str, bytes] = {}
        self.tombstones: set[str] = set()


class DataEngine:
    def __init__(self, shard_count: int = 8, write_cost: float = 0.0):
        if shard_count < 1:
            raise ValueError("shard_count must be positive")
        self._shards = [_Shard() for _ in range(shard_count)]
        self._seq_lock = threading.Lock()
        self._next_seq = 1
        # Fault injection: when set, the next N writes raise TransientWriteError.
        self._fault_lock = threading.Lock()
        self._transient_faults_remaining = 0
        self._write_cost = write_cost

    @property
    def shard_count(self) -> int:
        return len(self._shards)

    def _shard_index(self, key: str) -> int:
        return hash(key) % len(self._shards)

    def shard_for(self, key: str) -> _Shard:
        return self._shards[self._shard_index(key)]

    def next_seq(self) -> int:
        with self._seq_lock:
            seq = self._next_seq
            self._next_seq += 1
            return seq

    def last_allocated_seq(self) -> int:
        """Highest sequence handed out so far (0 before the first write)."""
        with self._seq_lock:
            return self._next_seq - 1

    def inject_transient_faults(self, count: int) -> None:
        with self._fault_lock:
            self._transient_faults_remaining += count

    def inject_fault_bursts(self, total: int, burst_size: int) -> None:
        """Schedule ``total`` faults as small bursts separated by gaps.

        Real transient failures (flaky WAL flush, brief disk stall) arrive in
        short clusters rather than one long outage, so retrying writers get
        recovery windows between bursts.
        """
        remaining = total
        while remaining > 0:
            size = min(burst_size, remaining)
            with self._fault_lock:
                self._transient_faults_remaining += size
            remaining -= size
            if remaining > 0:
                time.sleep(0.01)

    def _consume_fault(self) -> bool:
        with self._fault_lock:
            if self._transient_faults_remaining > 0:
                self._transient_faults_remaining -= 1
                return True
            return False

    def write(self, key: str, value: bytes | None) -> int:
        """Persist one record and return its monotonically increasing seq.

        Raises TransientWriteError before any mutation, so the caller can
        safely retry the same write.
        """
        if self._consume_fault():
            raise TransientWriteError(f"transient failure writing {key!r}")
        if self._write_cost:
            time.sleep(self._write_cost)
        seq = self.next_seq()
        shard = self.shard_for(key)
        with shard.lock:
            if value is None:
                shard.data.pop(key, None)
                shard.tombstones.add(key)
            else:
                shard.data[key] = value
                shard.tombstones.discard(key)
        return seq

    def snapshot_shard(self, index: int) -> list[Record]:
        """Copy one shard.  Only writers of this shard are blocked."""
        shard = self._shards[index]
        with shard.lock:
            live = [
                Record(seq=-1, key=key, value=value)
                for key, value in shard.data.items()
            ]
            dead = [
                Record(seq=-1, key=key, value=None)
                for key in shard.tombstones
            ]
        return live + dead

    def read(self, key: str) -> bytes | None:
        shard = self.shard_for(key)
        with shard.lock:
            if key in shard.tombstones:
                return None
            return shard.data.get(key)
