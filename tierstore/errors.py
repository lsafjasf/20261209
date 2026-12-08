"""Errors raised by the tiered object store."""


class TierStoreError(Exception):
    """Base class for all store errors."""


class NotFoundError(TierStoreError, KeyError):
    """The requested key does not exist."""


class IntegrityError(TierStoreError):
    """Stored bytes failed size or digest validation."""


class VersionConflict(TierStoreError):
    """A write or migration used an stale object generation."""


class DiskBudgetExceeded(TierStoreError):
    """A write would exceed the hard disk budget."""


class MigrationDeferred(TierStoreError):
    """A migration needs temporary space that is not currently available."""

