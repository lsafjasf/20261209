"""Error types used by MergeKV."""


class MergeKVError(Exception):
    """Base class for all store errors."""


class SegmentCorruption(MergeKVError):
    """A segment failed magic, boundary, or checksum validation."""


class ManifestCorruption(MergeKVError):
    """The manifest could not be loaded safely."""


class MergeConflict(MergeKVError):
    """The same key was observed with different values at one sequence."""


class TempBudgetExceeded(MergeKVError):
    """A staged segment would exceed its reserved temporary-space quota."""


class StoreClosed(MergeKVError):
    """The store has already been closed."""

