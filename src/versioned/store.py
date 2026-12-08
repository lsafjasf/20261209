"""Versioned key-value store: linearizable restore/delete with bounded retention.

Concurrency model
-----------------
Every key owns an independent lock; all operations on a key (put, delete,
restore, retention trim) serialize on that lock, so each key's version history
is a single linearizable append-only sequence. Two rules make the tricky
interleavings safe:

1. Restore and delete are invalidating barriers. Both bump the key's epoch.
   A two-phase write (``begin_write`` -> ``put(token=...)``) commits only if
   the epoch AND the next sequence number are unchanged, so a write prepared
   before a delete/restore can never land after it. This kills the "stale
   write overwrites the delete marker" race: the tombstone always gets a
   higher seq than any write prepared before it, and the stale write is
   rejected with ``StaleWriteError`` instead of resurrecting the key.

2. Restore is append-only. Restoring never rewrites or truncates history; it
   appends a new version that copies the target version's bytes. A confirmed
   concurrent put therefore either linearizes before the restore (and stays
   in history, restorable) or after it (and becomes the new latest). No
   confirmed version is ever silently dropped.

Delete vs retention (semantics are NOT interchangeable)
-------------------------------------------------------
* ``delete`` is purely logical: it appends a tombstone version. History stays
  intact and restorable until retention evicts it.
* Retention is purely physical: it trims the oldest versions beyond the
  ``keep_last`` window but NEVER drops the latest version of a key. A
  tombstone that is the latest version is therefore always retained, so a
  deleted key can never be resurrected by retention, and retention never
  changes what ``get`` returns.

Cost bounds
-----------
* Restore is O(1): one indexed lookup plus one append, independent of
  history length; it only waits for the in-flight operation on the same key.
* Metadata is a fixed 16-byte header per retained version plus 32 bytes per
  key; retention bounds the number of retained versions per key, so metadata
  stays a small constant fraction of the retained payload bytes.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Optional


class StaleWriteError(Exception):
    """A two-phase write lost the race with a delete/restore (or any append)."""


class UnknownVersionError(Exception):
    """The requested version never existed or was evicted by retention."""


VERSION_META_BYTES = 16  # seq (8) + epoch/flags (8)
KEY_META_BYTES = 32      # per-key index/lock bookkeeping


@dataclass(frozen=True)
class Version:
    seq: int
    value: Optional[bytes]  # None iff this version is a tombstone
    deleted: bool
    epoch: int


@dataclass(frozen=True)
class WriteToken:
    """Fencing token for a two-phase (read-modify-write) put."""

    key: str
    epoch: int
    next_seq: int


class _KeyHistory:
    __slots__ = ("lock", "epoch", "base_seq", "versions")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.epoch = 0
        self.base_seq = 0  # seq of versions[0]
        self.versions: list[Version] = []

    @property
    def next_seq(self) -> int:
        return self.base_seq + len(self.versions)

    def at(self, seq: int) -> Version:
        index = seq - self.base_seq
        if index < 0:
            raise UnknownVersionError(f"version {seq} was evicted by retention")
        if index >= len(self.versions):
            raise UnknownVersionError(f"version {seq} does not exist")
        return self.versions[index]


class VersionedStore:
    """Thread-safe versioned KV store.

    Args:
        keep_last: retention window - newest versions kept per key. The
            latest version is always kept, so ``keep_last`` must be >= 1.
            ``None`` disables retention (keep everything).
    """

    def __init__(self, keep_last: Optional[int] = None):
        if keep_last is not None and keep_last < 1:
            raise ValueError("keep_last must be >= 1: the latest version is always kept")
        self._keep_last = keep_last
        self._guard = threading.Lock()  # guards the key map only
        self._keys: dict[str, _KeyHistory] = {}

    def _history(self, key: str, create: bool = True) -> Optional[_KeyHistory]:
        with self._guard:
            hist = self._keys.get(key)
            if hist is None and create:
                hist = _KeyHistory()
                self._keys[key] = hist
            return hist

    def _append_locked(self, hist: _KeyHistory, version: Version) -> int:
        hist.versions.append(version)
        self._trim_locked(hist)
        return version.seq

    def _trim_locked(self, hist: _KeyHistory) -> None:
        # Retention is physical compaction only: it drops the oldest versions
        # beyond the window and never touches the latest version, so it cannot
        # change visibility (a live key stays live, a tombstone stays on top).
        if self._keep_last is None:
            return
        excess = len(hist.versions) - self._keep_last
        if excess > 0:
            del hist.versions[:excess]
            hist.base_seq += excess

    def begin_write(self, key: str) -> WriteToken:
        """Start a two-phase write; the token goes stale on ANY confirmed
        append (put/delete/restore) to this key."""
        hist = self._history(key)
        with hist.lock:
            return WriteToken(key=key, epoch=hist.epoch, next_seq=hist.next_seq)

    def put(self, key: str, value: bytes, token: Optional[WriteToken] = None) -> int:
        """Append a new version. With a token, commit only if nothing was
        confirmed on this key since ``begin_write`` (else StaleWriteError)."""
        hist = self._history(key)
        with hist.lock:
            if token is not None:
                if token.key != key:
                    raise ValueError("token was issued for a different key")
                if token.epoch != hist.epoch or token.next_seq != hist.next_seq:
                    raise StaleWriteError(
                        f"write to {key!r} is stale: a delete/restore/put was "
                        "confirmed after begin_write")
            version = Version(hist.next_seq, bytes(value), False, hist.epoch)
            return self._append_locked(hist, version)

    def delete(self, key: str) -> int:
        """Append a tombstone and fence off writes prepared before it."""
        hist = self._history(key)
        with hist.lock:
            version = Version(hist.next_seq, None, True, hist.epoch)
            seq = self._append_locked(hist, version)
            hist.epoch += 1  # stale writes can no longer land on top
            return seq

    def restore(self, key: str, seq: int) -> int:
        """Append a new version copying version `seq` (value or tombstone).

        O(1): one indexed lookup plus one append. Waits only for the
        in-flight operation on this key, then linearizes after it - so a
        confirmed concurrent write is never lost, it just orders before or
        after the restore.
        """
        hist = self._history(key, create=False)
        if hist is None:
            raise UnknownVersionError(f"{key!r} has no version {seq}")
        with hist.lock:
            target = hist.at(seq)  # raises if evicted or never existed
            version = Version(hist.next_seq, target.value, target.deleted, hist.epoch)
            new_seq = self._append_locked(hist, version)
            hist.epoch += 1  # fence writes prepared against pre-restore state
            return new_seq

    def get(self, key: str, seq: Optional[int] = None) -> Optional[bytes]:
        """Latest visible value, or the value at `seq`. None if deleted."""
        hist = self._history(key, create=False)
        if hist is None:
            return None
        with hist.lock:
            if seq is not None:
                version = hist.at(seq)
            elif hist.versions:
                version = hist.versions[-1]
            else:
                return None
            return None if version.deleted else version.value

    def version(self, key: str, seq: int) -> Version:
        """The exact historical version (tombstones included)."""
        hist = self._history(key, create=False)
        if hist is None:
            raise UnknownVersionError(f"{key!r} has no version {seq}")
        with hist.lock:
            return hist.at(seq)

    def versions(self, key: str) -> list[Version]:
        """Snapshot of the retained history, oldest first."""
        hist = self._history(key, create=False)
        if hist is None:
            return []
        with hist.lock:
            return list(hist.versions)

    def latest_seq(self, key: str) -> Optional[int]:
        hist = self._history(key, create=False)
        if hist is None:
            return None
        with hist.lock:
            return hist.next_seq - 1 if hist.versions else None

    def enforce_retention(self) -> None:
        """Trim every key to the keep_last window (idempotent; appends
        already trim incrementally)."""
        with self._guard:
            hists = list(self._keys.values())
        for hist in hists:
            with hist.lock:
                self._trim_locked(hist)

    def metadata_bytes(self) -> int:
        """Logical metadata size: fixed header per retained version + per key."""
        with self._guard:
            hists = list(self._keys.values())
        total = 0
        for hist in hists:
            with hist.lock:
                total += KEY_META_BYTES + VERSION_META_BYTES * len(hist.versions)
        return total

    def data_bytes(self) -> int:
        """Total payload bytes of retained live (non-tombstone) versions."""
        with self._guard:
            hists = list(self._keys.values())
        total = 0
        for hist in hists:
            with hist.lock:
                total += sum(len(v.value) for v in hist.versions if v.value is not None)
        return total
