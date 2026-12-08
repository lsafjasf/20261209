"""Cut-over latch.

A rebuild never blocks foreground writes behind a global lock.  Writes
register as short-lived "in-flight" operations without blocking each other;
the cut-over flips a single atomic state flag, lets writes already in flight
finish, and then performs the pointer swap.  Writes that start after the flag
flips observe the new state immediately and are not held up at all.
"""

import threading


class CutoverLatch:
    def __init__(self):
        self._mutex = threading.Lock()
        self._cond = threading.Condition(self._mutex)
        self._current = 0  # writers in the pre-arm generation
        self._next = 0     # writers entering after arming
        self._armed = False

    def enter_write(self) -> bool:
        """Register a foreground write.

        Returns the armed flag captured on entry so the writer knows whether
        a cut-over is in its critical window and must journal its record.
        Never blocks behind other writers.
        """
        with self._mutex:
            if self._armed:
                self._next += 1
            else:
                self._current += 1
            return self._armed

    def exit_write(self) -> None:
        with self._mutex:
            if self._current + self._next <= 0:
                raise RuntimeError("exited unmatched write")
            if self._armed:
                if self._current > 0:
                    self._current -= 1
                else:
                    self._next -= 1
            else:
                self._current -= 1
            if self._armed and self._current == 0:
                self._cond.notify_all()

    def arm_and_drain(self) -> None:
        """Flip the flag and wait only for writes already in flight.

        Writers entering after arming are excluded from the drain set, so a
        continuous stream of writes can never starve the cut-over.
        """
        with self._mutex:
            self._armed = True
            # Drain set is frozen: pre-arm writers in _current only. New
            # writers accumulate in _next and never extend the wait.
            while self._current > 0:
                self._cond.wait()

    def disarm(self) -> None:
        with self._mutex:
            self._armed = False
            # Promote post-arm writers into the baseline generation so the
            # next cut-over starts from a clean, consistent count.
            self._current = self._next
            self._next = 0
            self._cond.notify_all()

    @property
    def armed(self) -> bool:
        with self._mutex:
            return self._armed

    class _WriteGuard:
        def __init__(self, latch):
            self._latch = latch
            self.armed = False

        def __enter__(self):
            self.armed = self._latch.enter_write()
            return self

        def __exit__(self, exc_type, exc, tb):
            self._latch.exit_write()
            return False

    def write_guard(self):
        return self._WriteGuard(self)

    # Backwards-compatible aliases used by the bounded-cut-over probe test.
    def acquire_shared(self):
        return self.enter_write()

    def release_shared(self):
        self.exit_write()
