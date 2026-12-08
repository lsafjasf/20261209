"""Public data models for the scheduler: priorities, handles and stats."""

from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from typing import Any


class Priority(enum.IntEnum):
    """Task priority.

    Lower numeric value means higher scheduling precedence, matching the
    convention used by operating-system nice levels.
    """

    HIGH = 0
    NORMAL = 1
    LOW = 2


# Internal task lifecycle states.
STATE_QUEUED = "queued"
STATE_RUNNING = "running"
# A running task parked its slot while awaiting a slow resource or yielding.
STATE_PARKED = "parked"
STATE_DONE = "done"
STATE_CANCELLED = "cancelled"
STATE_FAILED = "failed"


@dataclass
class TaskHandle:
    """User-facing handle for a submitted task.

    The handle stays alive until the task reaches a terminal state, so
    :meth:`result` and :meth:`cancel` work even after the scheduler has
    forgotten the internal pending record.
    """

    task_id: int
    name: str
    future: Any
    scheduler: Any = None
    submitted_at: float = field(default_factory=time.monotonic)

    def cancel(self) -> bool:
        """Cancel the task.

        Returns ``True`` when cancellation was delivered to a live task; a
        task that already reached a terminal state returns ``False``.
        Cancelling a parent also cancels every nested child.
        """
        if self.scheduler is None:
            return False
        return self.scheduler.cancel(self.task_id)

    def done(self) -> bool:
        return self.future.done()

    def cancelled(self) -> bool:
        return self.future.cancelled()

    async def result(self) -> Any:
        """Await the task result, raising its failure or cancellation."""
        return await self.future

    async def aclose(self) -> None:
        """Best-effort cancellation for ``async with`` style cleanup."""
        if not self.future.done():
            self.cancel()
        try:
            await self.future
        except BaseException:
            pass


@dataclass(frozen=True)
class SchedulerStats:
    """Point-in-time snapshot of scheduler counters."""

    slots: int
    running: int
    parked: int
    queued: int
    capacity_inflight: int
    inflight: int
    completed: int
    failed: int
    cancelled: int
    resource_waiters: int
    resource_holders: int
    wait_queue_p99_ms: float
    wait_queue_max_ms: float

    @property
    def free_slots(self) -> int:
        """Slots that can immediately start a new task."""
        return max(0, self.slots - self.running)
