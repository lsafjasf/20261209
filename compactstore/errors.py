"""Exception types for compactstore."""


class CompactStoreError(Exception):
    """Base class for all compactstore errors."""


class NotFoundError(CompactStoreError, KeyError):
    """Raised when reading a key that is absent or has been deleted."""


class ClosedError(CompactStoreError):
    """Raised when an operation hits an engine that has been closed."""


class WriteBackpressureTimeout(CompactStoreError):
    """Raised when a write cannot enter the commit queue in time."""


class CorruptRecordError(CompactStoreError):
    """Raised when a WAL/SST record fails its CRC check on replay."""
