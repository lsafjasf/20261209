"""Per-node slot storage: ordered commit log, versioned values and the
``write_id`` idempotency ledger that travels with a slot during migration.

Every committed write gets a slot-local monotonic ``seq`` and one log frame.
The idempotency ledger maps ``write_id`` -> its original commit record, so a
retried write (after a redirect / timeout) has exactly one effect even if it
reaches the destination owner after cutover.
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass

from .routing import fnv1a64


@dataclass(frozen=True)
class Frame:
    """One committed write in a slot's log."""

    seq: int
    write_id: str
    key: str
    value: bytes

    def digest(self) -> str:
        h = hashlib.sha256()
        h.update(str(self.seq).encode())
        h.update(b"\x00")
        h.update(self.write_id.encode("utf-8"))
        h.update(b"\x00")
        h.update(self.key.encode("utf-8"))
        h.update(b"\x00")
        h.update(self.value)
        return h.hexdigest()


@dataclass(frozen=True)
class WriteRecord:
    write_id: str
    key: str
    seq: int
    value: bytes


@dataclass(frozen=True)
class PutOutcome:
    write_id: str
    key: str
    seq: int
    applied: bool
    deduped: bool


class SlotState:
    def __init__(self, slot: int):
        self.slot = slot
        # Serializes commit / cutover-barrier sections. Point reads intentionally
        # do not take this lock: value records are immutable and dict reference
        # replacement is atomic under CPython's GIL.
        self.lock = threading.RLock()
        self.data: dict[str, Frame] = {}
        self.seen: dict[str, WriteRecord] = {}
        self.log: list[Frame] = []
        self.next_seq = 1

    def last_seq(self) -> int:
        return self.next_seq - 1

    def frames_after(self, seq: int) -> list[Frame]:
        """Return log frames with ``frame.seq > seq`` (caller may hold lock)."""
        return [frame for frame in self.log if frame.seq > seq]

    def checksum(self) -> str:
        """Deterministic fingerprint of the full slot state."""
        h = hashlib.sha256()
        h.update(f"slot={self.slot};seq={self.last_seq()};".encode())
        for frame in self.log:
            h.update(frame.digest().encode())
            h.update(b";")
        h.update(f"seen={len(self.seen)}".encode())
        return h.hexdigest()


class SlotStore:
    """Holds all slots hosted by one node."""

    def __init__(self, node_id: str):
        self.node_id = node_id
        self._slots: dict[int, SlotState] = {}
        self._slots_lock = threading.Lock()

    def slot(self, slot: int, create: bool = True) -> SlotState | None:
        state = self._slots.get(slot)
        if state is not None or not create:
            return state
        with self._slots_lock:
            state = self._slots.get(slot)
            if state is None:
                state = SlotState(slot)
                self._slots[slot] = state
            return state

    def has_slot(self, slot: int) -> bool:
        return slot in self._slots

    def drop_slot(self, slot: int) -> None:
        with self._slots_lock:
            self._slots.pop(slot, None)

    def hosted_slots(self) -> list[int]:
        with self._slots_lock:
            return sorted(self._slots)

    def get(self, slot: int, key: str) -> Frame | None:
        state = self._slots.get(slot)
        if state is None:
            return None
        return state.data.get(key)

    def put(self, slot: int, write_id: str, key: str, value: bytes) -> PutOutcome:
        """Idempotent commit at this node for ``slot``."""
        state = self.slot(slot)
        assert state is not None
        with state.lock:
            existing = state.seen.get(write_id)
            if existing is not None:
                return PutOutcome(write_id, key, existing.seq,
                                  applied=False, deduped=True)
            seq = state.next_seq
            state.next_seq += 1
            frame = Frame(seq=seq, write_id=write_id, key=key, value=bytes(value))
            state.log.append(frame)
            state.data[key] = frame
            state.seen[write_id] = WriteRecord(write_id, key, seq, frame.value)
            return PutOutcome(write_id, key, seq, applied=True, deduped=False)

    def merge_frame(self, slot: int, frame: Frame) -> str:
        state = self.slot(slot)
        assert state is not None
        with state.lock:
            if frame.write_id in state.seen:
                return "deduped"
            if frame.seq <= state.last_seq():
                return "stale"
            if frame.seq != state.next_seq:
                # Migration ships a contiguous prefix; a gap means a bug.
                raise ValueError(
                    f"slot {slot}: non-contiguous frame seq {frame.seq} "
                    f"(expected {state.next_seq}) from {frame.write_id}"
                )
            state.next_seq += 1
            state.log.append(frame)
            state.data[frame.key] = frame
            state.seen[frame.write_id] = WriteRecord(
                frame.write_id, frame.key, frame.seq, frame.value
            )
            return "applied"

    def reset_slot_for_migration(self, slot: int) -> SlotState:
        """Prepare a clean destination slot before bulk copy."""
        with self._slots_lock:
            state = SlotState(slot)
            self._slots[slot] = state
            return state

    def fingerprint(self) -> int:
        """Cheap node-level fingerprint used by diagnostics."""
        total = 0
        for slot in self.hosted_slots():
            state = self._slots[slot]
            total ^= fnv1a64(state.checksum())
        return total
