"""Drain coordinator: the decommission state machine.

States:

* ``RUNNING``   - normal operation, traffic routed in, new tasks claimed.
* ``DRAINING``  - SIGTERM received: deregistered from discovery, existing
                  requests keep being served, no new tasks are claimed,
                  running tasks are asked to stop at their next checkpoint.
* ``STOPPED``    - hard deadline reached or all work handed off; the process
                  may exit. Any task still running has had its lease
                  released first, so another instance owns it.

The coordinator never blocks forever: every wait is bounded by a monotonic
deadline derived from ``timings.hard_deadline``.
"""

from __future__ import annotations

import enum
import threading
import time

from .timings import Timings


class State(enum.Enum):
    RUNNING = "running"
    DRAINING = "draining"
    STOPPED = "stopped"


class DrainCoordinator:
    def __init__(self, timings: Timings, clock: "callable | None" = None) -> None:
        self._timings = timings
        self._clock = clock or time.monotonic
        self._state = State.RUNNING
        self._cond = threading.Condition()
        # Monotonic instant at which the process must be gone, set on drain.
        self._deadline: float | None = None
        # Number of HTTP requests currently inside the handler.
        self._inflight = 0

    @property
    def timings(self) -> Timings:
        return self._timings

    @property
    def state(self) -> State:
        with self._cond:
            return self._state

    @property
    def hard_deadline(self) -> float | None:
        with self._cond:
            return self._deadline

    # -- request tracking -------------------------------------------------

    def enter_request(self) -> bool:
        """Register an in-flight request.

        Returns ``True`` if the request may be handled, ``False`` if the
        instance is already past its drain window and must ask the caller
        to retry elsewhere (HTTP 503 + Retry-After: 0).
        """
        with self._cond:
            if self._state is State.STOPPED:
                return False
            self._inflight += 1
            return True

    def exit_request(self) -> None:
        with self._cond:
            self._inflight -= 1
            if self._inflight <= 0:
                self._cond.notify_all()

    @property
    def inflight(self) -> int:
        with self._cond:
            return self._inflight

    # -- lifecycle --------------------------------------------------------

    def begin_drain(self) -> float:
        """Move into DRAINING and return the hard deadline."""
        with self._cond:
            if self._state is not State.RUNNING:
                return self._deadline
            self._deadline = self._clock() + self._timings.hard_deadline
            self._state = State.DRAINING
            self._cond.notify_all()
            return self._deadline

    def should_cancel(self) -> bool:
        """True once draining starts; workers stop at their next checkpoint."""
        return self.state is not State.RUNNING

    def remaining(self) -> float:
        """Seconds left until the hard deadline (never negative)."""
        with self._cond:
            if self._deadline is None:
                return float("inf")
            return max(0.0, self._deadline - self._clock())

    def wait_inflight(self, timeout: float) -> bool:
        """Wait until no requests are in flight or ``timeout`` elapses.

        Returns ``True`` if the drain reached zero in-flight requests.
        """
        with self._cond:
            end = self._clock() + max(0.0, timeout)
            while self._inflight > 0:
                left = end - self._clock()
                if left <= 0.0:
                    return self._inflight == 0
                self._cond.wait(timeout=left)
            return True

    def mark_stopped(self) -> None:
        with self._cond:
            self._state = State.STOPPED
            self._cond.notify_all()

    def wait_for_drain(self, timeout: float | None = None) -> bool:
        """Block the calling (signal) thread until STOPPED."""
        with self._cond:
            end = None if timeout is None else self._clock() + timeout
            while self._state is not State.STOPPED:
                left = None if end is None else end - self._clock()
                if left is not None and left <= 0:
                    return False
                self._cond.wait(timeout=left)
            return True
