"""Exception types raised by :mod:`slotsched`.

All scheduler errors derive from :class:`SchedulerError` so callers can catch
the whole family with a single ``except`` clause.
"""

from __future__ import annotations


class SchedulerError(Exception):
    """Base class for every scheduler-specific failure."""


class SchedulerClosedError(SchedulerError):
    """A task was submitted after the scheduler entered shutdown."""


class QueueFullError(SchedulerError):
    """The bounded admission queue is full; the caller must apply backpressure."""


class TaskCancelledError(SchedulerError):
    """A task (or one of its nested children) was cancelled."""


class SlowResourceClosedError(SchedulerError):
    """A waiter called :meth:`release` on an already-closed slow resource."""
