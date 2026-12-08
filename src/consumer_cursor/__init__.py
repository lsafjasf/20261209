"""Consumer cursor recovery: zero skips, zero permanent duplicates.

Public entry points::

    from consumer_cursor import Consumer, CursorCheckpoint, IdempotentSink, RecordLog
    from consumer_cursor.scenario import generate_backlog, catch_up_with_restarts, Fault
"""

from .consumer import Consumer, CrashInjected, ConsumerStats, record_key
from .cursor import CursorCheckpoint, CursorState
from .log import RecordLog
from .sink import IdempotentSink, SinkStats, default_effect
from .frame import CorruptFrame, TornTail, encode_frame

__version__ = "1.0.0"

__all__ = [
    "Consumer",
    "ConsumerStats",
    "CrashInjected",
    "CursorCheckpoint",
    "CursorState",
    "RecordLog",
    "IdempotentSink",
    "SinkStats",
    "default_effect",
    "record_key",
    "CorruptFrame",
    "TornTail",
    "encode_frame",
]
