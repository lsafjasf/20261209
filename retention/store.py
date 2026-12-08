"""Object catalog with durable protection and recoverable deletions.

Deletion is split into two stages so that a mistaken eligibility decision
can never destroy data:

1. :meth:`ObjectStore.tombstone` moves a LIVE object to TOMBSTONED but keeps
   its full record. The object is no longer visible to normal reads yet can
   be fully restored.
2. :meth:`ObjectStore.purge` removes a tombstone permanently. It refuses to
   purge a protected object even if it was tombstoned while unprotected and
   protected later, so protection is a final safety gate at the physical
   deletion point.

Every mutating check (protection, state, bucket) and its effect happen under
the same lock, which is the invariant the cleanup engine relies on to prove
that a protected object is never deleted.
"""

from __future__ import annotations

from dataclasses import dataclass
import enum
import threading
from typing import Iterable, Iterator


class ObjectState(enum.Enum):
    LIVE = "live"
    TOMBSTONED = "tombstoned"


@dataclass
class ObjectRecord:
    oid: str
    bucket: str
    created_at: float
    protected: bool = False
    state: ObjectState = ObjectState.LIVE
    size: int = 0
    tombstoned_at: float | None = None

    def age(self, now: float) -> float:
        return now - self.created_at


class StoreError(RuntimeError):
    """Base class for object-store errors."""


class ProtectedDeletionError(StoreError):
    """Raised when an operation would destroy a protected object."""


class ObjectStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._objects: dict[str, ObjectRecord] = {}
        # Counters for hard requirements; mis_deletions must stay 0.
        self.mis_deletions = 0
        self.tombstoned = 0
        self.purged = 0
        self.restored = 0

    def put(self, oid: str, bucket: str, created_at: float,
            protected: bool = False, size: int = 0) -> ObjectRecord:
        with self._lock:
            record = ObjectRecord(
                oid=oid, bucket=bucket, created_at=created_at,
                protected=protected, size=size)
            self._objects[oid] = record
            return record

    def get(self, oid: str) -> ObjectRecord | None:
        with self._lock:
            return self._objects.get(oid)

    def is_protected(self, oid: str) -> bool:
        with self._lock:
            record = self._objects.get(oid)
            return bool(record and record.protected)

    def set_protected(self, oid: str, protected: bool) -> bool:
        """Flip the protection flag. False if the object no longer exists."""
        with self._lock:
            record = self._objects.get(oid)
            if record is None:
                return False
            record.protected = protected
            return True

    def __len__(self) -> int:
        with self._lock:
            return len(self._objects)

    def iter_bucket(self, bucket: str,
                    slice_size: int = 5000) -> Iterator[ObjectRecord]:
        """Yield records of one bucket, re-acquiring the lock per slice."""
        with self._lock:
            oids = list(self._objects.keys())
        for start in range(0, len(oids), slice_size):
            with self._lock:
                chunk = [
                    self._objects[oid]
                    for oid in oids[start:start + slice_size]
                    if oid in self._objects
                    and self._objects[oid].bucket == bucket
                ]
            for record in chunk:
                yield record

    def all_oids(self) -> Iterable[str]:
        with self._lock:
            return list(self._objects.keys())

    # ------------------------------------------------------------------
    # Two-stage deletion
    # ------------------------------------------------------------------
    def tombstone(self, oid: str, now: float) -> bool:
        """Logical delete. False if missing or already tombstoned."""
        with self._lock:
            record = self._objects.get(oid)
            if record is None or record.state is ObjectState.TOMBSTONED:
                return False
            record.state = ObjectState.TOMBSTONED
            record.tombstoned_at = now
            self.tombstoned += 1
            return True

    def restore(self, oid: str) -> bool:
        """Undo a tombstone; the object becomes LIVE again."""
        with self._lock:
            record = self._objects.get(oid)
            if record is None or record.state is ObjectState.LIVE:
                return False
            record.state = ObjectState.LIVE
            record.tombstoned_at = None
            self.restored += 1
            return True

    def purge(self, oid: str) -> bool:
        """Permanently remove a tombstone; protected objects are rejected."""
        with self._lock:
            record = self._objects.get(oid)
            if record is None:
                return False
            if record.protected:
                raise ProtectedDeletionError(
                    f"refusing to purge protected object {oid}")
            if record.state is ObjectState.LIVE:
                return False
            del self._objects[oid]
            self.purged += 1
            return True

    # ------------------------------------------------------------------
    # Atomic eligibility-gated deletion. The check and the effect run in
    # the same critical section, so a protection flag raised concurrently
    # is always observed before the object can be removed. Returning a
    # reason (instead of raising) lets the engine account every skip.
    # ------------------------------------------------------------------
    def tombstone_if_eligible(self, oid: str, *, bucket: str, now: float,
                              min_age_seconds: float) -> str:
        with self._lock:
            record = self._objects.get(oid)
            if record is None:
                return "missing"
            if record.state is ObjectState.TOMBSTONED:
                return "already_tombstoned"
            if record.bucket != bucket:
                return "out_of_scope"
            if record.protected:
                return "protected"
            if record.age(now) < min_age_seconds:
                return "too_young"
            record.state = ObjectState.TOMBSTONED
            record.tombstoned_at = now
            self.tombstoned += 1
            return "tombstoned"

    def purge_if_unprotected(self, oid: str) -> str:
        with self._lock:
            record = self._objects.get(oid)
            if record is None:
                return "missing"
            if record.state is ObjectState.LIVE:
                return "live"
            if record.protected:
                # Protected while in limbo: revive it instead of destroying.
                record.state = ObjectState.LIVE
                record.tombstoned_at = None
                self.restored += 1
                return "protected_restored"
            del self._objects[oid]
            self.purged += 1
            return "purged"
