"""Bounded-memory durable task queue.

The public surface is intentionally small:

* :class:`service.queue.BoundedQueue` - durable queue with a bounded RAM cache
* :class:`service.wal.WAL` - group-committed write-ahead log
* :func:`service.server.serve` - HTTP front-end

Only the Python standard library is used.
"""

from .queue import BoundedQueue, QueueConfig
from .wal import WAL

__all__ = ["BoundedQueue", "QueueConfig", "WAL"]
