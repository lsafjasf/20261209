"""Exceptions raised by the dependency index.

The query contract is deliberately fail-closed: an exception means the
caller did not receive a complete ancestor set.  It never means "here is
whatever the index happened to know".
"""


class DependencyIndexError(Exception):
    """Base class for all index failures."""


class EntityNotFound(DependencyIndexError):
    """The requested key has no live entity."""


class EntityGone(DependencyIndexError):
    """The exact entity version is no longer live."""


class IdentityConflict(DependencyIndexError):
    """One identity token was reused for different content or edges."""


class UnknownDependency(DependencyIndexError):
    """An edge names a version that has never been indexed."""


class CycleError(DependencyIndexError):
    """An update would create a dependency cycle."""


class StaleIndexError(DependencyIndexError):
    """The local view is older than the caller's required epoch."""


class IsolationTimeout(DependencyIndexError):
    """A consistent local read snapshot could not be acquired in time."""


class QueryTimeout(DependencyIndexError):
    """A complete ancestor answer did not fit inside the query budget."""
