"""Bounded admission control for slow-disk overload.

Two independent ceilings protect the gateway:

* a byte budget is reserved per active request, so the sum of streaming
  buffers can never exceed ``memory_budget_bytes``;
* a bounded FIFO queue plus a deadline means waiting requests cannot
  accumulate without limit or wait forever.

Reads are non-critical by default and may be shed, but only while the
rolling rejection ratio stays inside ``reject_fraction``. Writes and
requests explicitly marked critical use a reserved lane and are never
shed voluntarily. Once the rejection budget for a window is exhausted,
non-critical requests keep waiting (up to the deadline) instead of being
rejected, so a short overload does not turn into a mass rejection.
"""

from __future__ import annotations

import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque, Optional


class AdmissionRejected(Exception):
    """The request was not admitted; the HTTP layer maps it to 503."""

    def __init__(self, reason: str, *, retry_after: float = 0.05) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retry_after = retry_after


class MemoryExhausted(AdmissionRejected):
    """The reserved streaming-buffer budget is fully pinned."""


@dataclass
class _Ticket:
    critical: bool
    deadline: float
    granted: bool = False
    cancelled: bool = False


class AdmissionController:
    """Thread-safe admission gate shared by every gateway request."""

    def __init__(
        self,
        *,
        max_active: int = 256,
        critical_reserved: int = 16,
        max_queue: int = 512,
        wait_timeout: float = 0.5,
        memory_budget_bytes: int = 512 * 1024 * 1024,
        per_request_bytes: int = 640 * 1024,
        reject_fraction: float = 0.10,
        reject_window: int = 2000,
        max_defer_seconds: float = 10.0,
        queue_overflow: int = 512,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_active <= 0:
            raise ValueError("max_active must be positive")
        if not 0 <= critical_reserved <= max_active:
            raise ValueError("critical_reserved must be within max_active")
        if max_queue < 0 or wait_timeout < 0:
            raise ValueError("queue and timeout must be non-negative")
        if memory_budget_bytes <= 0 or per_request_bytes <= 0:
            raise ValueError("memory limits must be positive")
        if not 0 < reject_fraction <= 1:
            raise ValueError("reject_fraction must be in (0, 1]")
        if reject_window <= 0:
            raise ValueError("reject_window must be positive")
        if max_defer_seconds < 0 or queue_overflow < 0:
            raise ValueError("defer limits must be non-negative")
        self.max_active = max_active
        self.critical_reserved = critical_reserved
        self.max_queue = max_queue
        self.wait_timeout = wait_timeout
        self.memory_budget_bytes = memory_budget_bytes
        self.per_request_bytes = per_request_bytes
        self.reject_fraction = reject_fraction
        self.reject_window = reject_window
        self.max_defer_seconds = max_defer_seconds
        self.queue_overflow = queue_overflow
        self._clock = clock
        self._cv = threading.Condition(threading.RLock())
        self._active = 0
        self._active_noncritical = 0
        self._active_critical = 0
        self._reserved_bytes = 0
        self._peak_reserved_bytes = 0
        self._critical_queue: Deque[_Ticket] = deque()
        self._noncritical_queue: Deque[_Ticket] = deque()
        self._offered_noncritical = 0
        self._offered_critical = 0
        self._admitted_noncritical = 0
        self._admitted_critical = 0
        self._rejected_noncritical = 0
        self._rejected_critical = 0
        self._window_events = 0
        self._window_rejected = 0
        self._timeouts = 0
        self._budget_overruns = 0
        self._external_rejections = 0
        self._forced_rejections = 0
        self._deferred_timeouts = 0

    # ------------------------------------------------------------------
    # Internal helpers. All run while holding ``_cv``.
    # ------------------------------------------------------------------

    def _reserve_for_one(self) -> bool:
        if self._reserved_bytes + self.per_request_bytes > self.memory_budget_bytes:
            return False
        self._reserved_bytes += self.per_request_bytes
        self._peak_reserved_bytes = max(
            self._peak_reserved_bytes, self._reserved_bytes
        )
        return True

    def _release_reservation(self) -> None:
        self._reserved_bytes -= self.per_request_bytes
        if self._reserved_bytes < 0:
            self._reserved_bytes = 0

    def _can_start(self, critical: bool) -> bool:
        if self._active >= self.max_active:
            return False
        if not critical and self._active_noncritical >= (
            self.max_active - self.critical_reserved
        ):
            return False
        return self._reserved_bytes + self.per_request_bytes <= self.memory_budget_bytes

    def _rejection_allowed(self) -> bool:
        events = self._window_events
        rejected = self._window_rejected
        return rejected + 1 <= int(self.reject_fraction * (events + 1))

    def _note_offer(self, critical: bool) -> None:
        if critical:
            self._offered_critical += 1
        else:
            self._offered_noncritical += 1
            self._window_events += 1
            if self._window_events >= self.reject_window:
                self._window_events = 0
                self._window_rejected = 0

    def _reject(self, critical: bool, reason: str) -> None:
        if critical:
            self._rejected_critical += 1
        else:
            self._rejected_noncritical += 1
            self._window_rejected += 1
        raise AdmissionRejected(reason)

    def _activate(self, ticket: _Ticket) -> None:
        self._active += 1
        if ticket.critical:
            self._active_critical += 1
            self._admitted_critical += 1
        else:
            self._active_noncritical += 1
            self._admitted_noncritical += 1
        self._reserve_for_one()
        ticket.granted = True

    def _dispatch(self) -> None:
        while True:
            if self._critical_queue and self._can_start(True):
                ticket = self._critical_queue.popleft()
                if ticket.cancelled:
                    continue
                self._activate(ticket)
                continue
            if self._noncritical_queue and self._can_start(False):
                ticket = self._noncritical_queue.popleft()
                if ticket.cancelled:
                    continue
                self._activate(ticket)
                continue
            break
        self._cv.notify_all()

    def _remove_ticket(self, ticket: _Ticket) -> None:
        ticket.cancelled = True
        if ticket.critical:
            try:
                self._critical_queue.remove(ticket)
            except ValueError:
                pass
        else:
            try:
                self._noncritical_queue.remove(ticket)
            except ValueError:
                pass

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def acquire(self, critical: bool = False, timeout: Optional[float] = None):
        """Reserve memory and a service slot, or raise AdmissionRejected."""

        limit = self.wait_timeout if timeout is None else timeout
        deadline = self._clock() + max(0.0, limit)
        hard_deadline = deadline + self.max_defer_seconds
        with self._cv:
            self._note_offer(critical)
            if self._can_start(critical):
                ticket = _Ticket(critical=critical, deadline=deadline)
                self._activate(ticket)
                return _Lease(self, ticket)
            total_waiting = len(self._critical_queue) + len(self._noncritical_queue)
            queue_limit = self.max_queue
            if critical:
                queue_limit += self.critical_reserved * 4
            queue_limit += self.queue_overflow
            if total_waiting >= queue_limit:
                if critical:
                    self._reject(True, "critical queue full")
                if self._rejection_allowed():
                    self._reject(False, "queue full")
                self._budget_overruns += 1
                self._reject(False, "queue full (rejection budget exhausted)")
            if not critical and total_waiting >= self.max_queue:
                if self._rejection_allowed():
                    self._reject(False, "queue full")
                self._deferred_timeouts += 1
            ticket = _Ticket(critical=critical, deadline=deadline)
            if critical:
                self._critical_queue.append(ticket)
            else:
                self._noncritical_queue.append(ticket)
            self._dispatch()
            while not ticket.granted:
                remaining = deadline - self._clock()
                if remaining <= 0:
                    now = self._clock()
                    if now >= hard_deadline:
                        self._remove_ticket(ticket)
                        self._timeouts += 1
                        self._dispatch()
                        if critical:
                            self._reject(True, "critical admission timeout")
                        if self._rejection_allowed():
                            self._reject(False, "admission timeout")
                        self._budget_overruns += 1
                        self._reject(False, "admission timeout (hard deadline)")
                    if critical:
                        self._deferred_timeouts += 1
                        deadline = min(
                            hard_deadline,
                            now + max(self.wait_timeout, 0.01),
                        )
                        self._cv.wait(0.01)
                        continue
                    if self._rejection_allowed():
                        self._remove_ticket(ticket)
                        self._timeouts += 1
                        self._dispatch()
                        self._reject(False, "admission timeout")
                    self._deferred_timeouts += 1
                    deadline = min(
                        hard_deadline,
                        now + max(self.wait_timeout, 0.01),
                    )
                    self._cv.wait(0.01)
                    continue
                self._cv.wait(min(remaining, 0.05))
            return _Lease(self, ticket)

    def record_connection_rejection(self) -> None:
        """Account for a connection dropped before headers were parsed."""

        with self._cv:
            self._external_rejections += 1

    def record_forced_rejection(self) -> None:
        with self._cv:
            self._forced_rejections += 1

    def release(self, ticket: _Ticket) -> None:
        with self._cv:
            if ticket.cancelled or not ticket.granted:
                return
            ticket.granted = False
            ticket.cancelled = True
            self._active -= 1
            if ticket.critical:
                self._active_critical -= 1
            else:
                self._active_noncritical -= 1
            self._release_reservation()
            self._dispatch()

    @property
    def rejection_ratio(self) -> float:
        with self._cv:
            offers = self._offered_noncritical
            rejected = self._rejected_noncritical
        if offers <= 0:
            return 0.0
        return rejected / offers

    @property
    def window_rejection_ratio(self) -> float:
        with self._cv:
            events = self._window_events
            rejected = self._window_rejected
        if events <= 0:
            return 0.0
        return rejected / events

    def snapshot(self) -> dict:
        with self._cv:
            return {
                "active": self._active,
                "active_critical": self._active_critical,
                "active_noncritical": self._active_noncritical,
                "queued_critical": len(self._critical_queue),
                "queued_noncritical": len(self._noncritical_queue),
                "offered_noncritical": self._offered_noncritical,
                "offered_critical": self._offered_critical,
                "admitted_noncritical": self._admitted_noncritical,
                "admitted_critical": self._admitted_critical,
                "rejected_noncritical": self._rejected_noncritical,
                "rejected_critical": self._rejected_critical,
                "rejection_ratio": (
                    self._rejected_noncritical / self._offered_noncritical
                    if self._offered_noncritical
                    else 0.0
                ),
                "window_rejection_ratio": (
                    self._window_rejected / self._window_events
                    if self._window_events
                    else 0.0
                ),
                "timeouts": self._timeouts,
                "deferred_timeouts": self._deferred_timeouts,
                "budget_overruns": self._budget_overruns,
                "external_rejections": self._external_rejections,
                "forced_rejections": self._forced_rejections,
                "reserved_bytes": self._reserved_bytes,
                "peak_reserved_bytes": self._peak_reserved_bytes,
                "memory_budget_bytes": self.memory_budget_bytes,
                "per_request_bytes": self.per_request_bytes,
            }


class _Lease:
    """A granted admission slot; release is idempotent."""

    __slots__ = ("_controller", "_ticket", "_released")

    def __init__(self, controller: AdmissionController, ticket: _Ticket) -> None:
        self._controller = controller
        self._ticket = ticket
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._controller.release(self._ticket)

    def __enter__(self) -> "_Lease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
