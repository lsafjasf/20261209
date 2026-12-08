"""Authoritative capacity ledger with bounded admission waits."""

from __future__ import annotations

import threading
import time
import math
from dataclasses import dataclass
from enum import Enum
from typing import Optional

from .errors import CapacityExceeded, InvalidCapacity, WriteTimeout


class Phase(str, Enum):
    STABLE = "stable"
    EXPANDING = "expanding"
    SHRINKING = "shrinking"


@dataclass(frozen=True, slots=True)
class CapacitySnapshot:
    capacity: int
    used: int
    reserved: int
    available: int
    generation: int
    phase: str
    target_capacity: Optional[int]
    resize_id: Optional[str]
    resizes_completed: int
    shrink_rejections: int
    admission_rejections: int
    write_errors: int
    capacity_mismatches: int

    @property
    def allocated(self) -> int:
        """Bytes already committed plus bytes reserved by live writes."""
        return self.used + self.reserved

    def as_dict(self) -> dict[str, int | str | None]:
        return {
            "capacity": self.capacity,
            "used": self.used,
            "reserved": self.reserved,
            "available": self.available,
            "generation": self.generation,
            "phase": self.phase,
            "target_capacity": self.target_capacity,
            "resize_id": self.resize_id,
            "resizes_completed": self.resizes_completed,
            "shrink_rejections": self.shrink_rejections,
            "admission_rejections": self.admission_rejections,
            "write_errors": self.write_errors,
            "capacity_mismatches": self.capacity_mismatches,
        }


@dataclass(frozen=True, slots=True)
class WriteTicket:
    id: int
    size: int


class CapacityLedger:
    """Single source of truth for reported capacity and write accounting."""

    def __init__(self, initial_capacity: int):
        _validate_capacity(initial_capacity)
        self._condition = threading.Condition(threading.RLock())
        self._capacity = initial_capacity
        self._used = 0
        self._reserved = 0
        self._generation = 0
        self._phase = Phase.STABLE.value
        self._target_capacity: Optional[int] = None
        self._resize_id: Optional[str] = None
        self._resizes_completed = 0
        self._shrink_rejections = 0
        self._admission_rejections = 0
        self._write_errors = 0
        self._capacity_mismatches = 0
        self._active_tickets: dict[int, int] = {}
        self._next_ticket_id = 1
        self._next_resize_id = 1

    @property
    def condition(self) -> threading.Condition:
        return self._condition

    def snapshot(self) -> CapacitySnapshot:
        with self._condition:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> CapacitySnapshot:
        return CapacitySnapshot(
            capacity=self._capacity,
            used=self._used,
            reserved=self._reserved,
            available=max(0, self._capacity - self._used - self._reserved),
            generation=self._generation,
            phase=self._phase,
            target_capacity=self._target_capacity,
            resize_id=self._resize_id,
            resizes_completed=self._resizes_completed,
            shrink_rejections=self._shrink_rejections,
            admission_rejections=self._admission_rejections,
            write_errors=self._write_errors,
            capacity_mismatches=self._capacity_mismatches,
        )

    def new_resize_id(self) -> str:
        with self._condition:
            resize_id = f"resize-{self._next_resize_id:06d}"
            self._next_resize_id += 1
            return resize_id

    def mark_resize_started(self, resize_id: str, target: int) -> None:
        direction = Phase.EXPANDING.value if target > self._capacity else Phase.SHRINKING.value
        with self._condition:
            self._phase = direction
            self._target_capacity = target
            self._resize_id = resize_id

    def reject_shrink(self) -> None:
        with self._condition:
            self._shrink_rejections += 1
            self._condition.notify_all()

    def finish_resize(self, target: int, *, backend_capacity: int) -> CapacitySnapshot:
        with self._condition:
            if backend_capacity != target:
                self._capacity_mismatches += 1
                self._condition.notify_all()
                raise RuntimeError(
                    f"backend capacity {backend_capacity} does not match target {target}"
                )
            self._capacity = target
            self._generation += 1
            self._phase = Phase.STABLE.value
            self._target_capacity = None
            self._resize_id = None
            self._resizes_completed += 1
            self._condition.notify_all()
            return self._snapshot_locked()

    def abort_resize(self) -> None:
        with self._condition:
            self._phase = Phase.STABLE.value
            self._target_capacity = None
            self._resize_id = None
            self._condition.notify_all()

    def admit(
        self,
        size: int,
        *,
        timeout: float = 5.0,
        clock=time.monotonic,
    ) -> WriteTicket:
        if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
            raise InvalidCapacity("write size must be a positive integer")
        if timeout is None:
            timeout = 5.0
        if not isinstance(timeout, (int, float)) or not math_finite(timeout) or timeout < 0:
            raise ValueError("write timeout must be a finite non-negative number of seconds")

        deadline = clock() + float(timeout)
        if not self._condition.acquire(timeout=max(0.0, timeout)):
            with self._condition:
                self._admission_rejections += 1
            raise WriteTimeout(f"timed out after {timeout:.3f}s waiting for capacity lock")
        try:
            while True:
                limit = self._capacity
                allocated = self._used + self._reserved
                if allocated + size <= limit:
                    ticket = WriteTicket(self._next_ticket_id, size)
                    self._next_ticket_id += 1
                    self._active_tickets[ticket.id] = size
                    self._reserved += size
                    self._condition.notify_all()
                    return ticket

                remaining = deadline - clock()
                if remaining <= 0:
                    self._admission_rejections += 1
                    self._condition.notify_all()
                    if size > limit:
                        raise CapacityExceeded(size, limit, self._used, self._reserved)
                    raise WriteTimeout(
                        f"capacity admission timed out after {timeout:.3f}s "
                        f"(size={size}, used={self._used}, reserved={self._reserved}, "
                        f"capacity={limit})"
                    )
                self._condition.wait(timeout=min(remaining, 0.05))
        finally:
            self._condition.release()

    def commit(self, ticket: WriteTicket) -> None:
        with self._condition:
            if ticket.id not in self._active_tickets:
                return
            self._active_tickets.pop(ticket.id)
            self._reserved -= ticket.size
            self._used += ticket.size
            self._condition.notify_all()

    def release(self, ticket: WriteTicket) -> None:
        with self._condition:
            if ticket.id not in self._active_tickets:
                return
            self._active_tickets.pop(ticket.id)
            self._reserved -= ticket.size
            self._condition.notify_all()

    def record_write_error(self) -> None:
        with self._condition:
            self._write_errors += 1

    def record_admission_rejection(self) -> None:
        with self._condition:
            self._admission_rejections += 1
            self._condition.notify_all()


def _validate_capacity(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise InvalidCapacity("capacity must be a positive integer number of bytes")


def math_finite(value: float) -> bool:
    return math.isfinite(value)
