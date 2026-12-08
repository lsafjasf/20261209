"""slotsched: peak-aware async task scheduling and cancellation.

Public surface:

* :class:`Scheduler` -- bounded, priority-aware slot scheduler that parks
  slots during slow-resource waits and releases everything on cancellation.
* :class:`SlowResource` -- resource primitive whose waiting time does not
  occupy an execution slot.
* :class:`Priority`, :class:`TaskHandle`, :class:`SchedulerStats` -- models.
* Error hierarchy from :mod:`slotsched.errors`.
"""

from __future__ import annotations

from .errors import (
    QueueFullError,
    SchedulerClosedError,
    SchedulerError,
    SlowResourceClosedError,
    TaskCancelledError,
)
from .model import Priority, SchedulerStats, TaskHandle
from .resource import SlowResource
from .scheduler import Scheduler

__all__ = [
    "Scheduler",
    "SlowResource",
    "Priority",
    "TaskHandle",
    "SchedulerStats",
    "SchedulerError",
    "SchedulerClosedError",
    "QueueFullError",
    "TaskCancelledError",
    "SlowResourceClosedError",
]

__version__ = "1.0.0"
