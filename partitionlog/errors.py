"""Exception types for the partition log recovery subsystem."""

from __future__ import annotations


class PartitionLogError(Exception):
    """Base class for all partition log errors."""


class FrameFormatError(PartitionLogError):
    """A frame cannot be decoded or violates the on-disk format."""


class TornTailError(FrameFormatError):
    """The final frame is truncated by a crash and can be repaired."""

    def __init__(self, message: str, *, valid_end: int, frame_start: int):
        super().__init__(message)
        self.valid_end = valid_end
        self.frame_start = frame_start


class ChecksumError(FrameFormatError):
    """A complete frame fails its CRC check (real corruption)."""


class SequenceError(PartitionLogError):
    """Frame or record sequences are duplicated or gapped."""


class DuplicateSequenceError(SequenceError):
    """A sequence number appears more than once."""


class SequenceGapError(SequenceError):
    """A sequence number is missing between two frames."""


class EmptyBatchError(PartitionLogError):
    """A batch must contain at least one record."""


class WriterBusyError(PartitionLogError):
    """Another process already holds the exclusive writer lock."""


class OffsetError(PartitionLogError):
    """Base class for consumer offset store errors."""


class OffsetRegressionError(OffsetError):
    """A committed offset would move backwards."""


class OffsetOutOfRangeError(OffsetError):
    """A committed offset is beyond the end of the log."""
