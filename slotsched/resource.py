"""Slow-resource primitive.

A :class:`SlowResource` models a backend where most of the latency is idle
waiting: remote RPCs, database locks, rate-limited APIs, long poll calls and
so on. Blocking a whole execution slot on such a wait leaves the CPU idle
while the slot cannot serve anyone else. :meth:`SlowResource.wait` therefore
parks the slot for the duration of the wait and reacquires it before the
caller resumes.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Optional

from .errors import SlowResourceClosedError


class SlowResource:
    """A capacity-limited resource whose waits do not hold scheduler slots."""

    def __init__(
        self, name: str = "slow", *, concurrency: Optional[int] = None
    ) -> None:
        self.name = name
        # ``concurrency`` bounds how many waiters may hold the resource at
        # once (e.g. a connection pool). ``None`` means unbounded.
        self._sem = (
            asyncio.BoundedSemaphore(concurrency)
            if concurrency is not None
            else None
        )
        self._closed = False
        self._holders = 0
        self._waiters = 0

    @property
    def holders(self) -> int:
        """Tasks currently inside a :meth:`wait` block."""
        return self._holders

    @property
    def waiters(self) -> int:
        """Tasks currently parked while waiting."""
        return self._waiters

    @property
    def closed(self) -> bool:
        return self._closed

    async def wait(self, delay: float) -> None:
        """Park the caller's slot, wait ``delay`` seconds, then resume it.

        Cancellation at any point releases both the resource capacity and
        the scheduler bookkeeping; nothing is leaked when a task is aborted.
        """
        if self._closed:
            raise SlowResourceClosedError(f"resource {self.name!r} is closed")
        scheduler = _current_scheduler()
        acquired = False
        parked = False
        holder_counted = False
        self._waiters += 1
        if scheduler is not None:
            scheduler._resource_waiter_enter()
        try:
            if self._sem is not None:
                await self._sem.acquire()
                acquired = True
            if scheduler is not None:
                await scheduler.suspend_slot(reason=f"resource:{self.name}")
                parked = True
            self._holders += 1
            holder_counted = True
            if scheduler is not None:
                scheduler._resource_holder_enter()
            try:
                await asyncio.sleep(delay)
            finally:
                if parked and scheduler is not None:
                    await scheduler.resume_slot()
        finally:
            self._waiters -= 1
            if scheduler is not None:
                scheduler._resource_waiter_exit()
            if holder_counted:
                self._holders -= 1
                if scheduler is not None:
                    scheduler._resource_holder_exit()
            if acquired:
                self._sem.release()

    def close(self) -> None:
        """Mark the resource closed; further :meth:`wait` calls fail fast."""
        self._closed = True

    @asynccontextmanager
    async def hold(self):
        """Park the slot for an arbitrary slow operation, not just a sleep.

        The slot is parked on entry and reacquired on exit (including
        cancellation), so callers waiting on futures, queues or external
        callbacks do not pin execution capacity either.
        """
        if self._closed:
            raise SlowResourceClosedError(f"resource {self.name!r} is closed")
        scheduler = _current_scheduler()
        acquired = False
        parked = False
        holder_counted = False
        self._waiters += 1
        if scheduler is not None:
            scheduler._resource_waiter_enter()
        try:
            if self._sem is not None:
                await self._sem.acquire()
                acquired = True
            if scheduler is not None:
                await scheduler.suspend_slot(reason=f"resource:{self.name}")
                parked = True
            self._holders += 1
            holder_counted = True
            if scheduler is not None:
                scheduler._resource_holder_enter()
            try:
                yield self
            finally:
                if parked and scheduler is not None:
                    await scheduler.resume_slot()
        finally:
            self._waiters -= 1
            if scheduler is not None:
                scheduler._resource_waiter_exit()
            if holder_counted:
                self._holders -= 1
                if scheduler is not None:
                    scheduler._resource_holder_exit()
            if acquired:
                self._sem.release()


def _current_scheduler():
    from .scheduler import current_pending

    pending = current_pending.get()
    if pending is not None and pending.handle is not None:
        return pending.handle.scheduler
    return None
