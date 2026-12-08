"""Exceptions raised by the fencing handover protocol."""


class FencingError(RuntimeError):
    """Base class for every handover-related failure."""


class NotOwnerError(FencingError):
    """Raised when an instance writes without holding the lease."""


class StaleTokenError(FencingError):
    """Raised when a write carries a token superseded by a newer owner.

    This is the resource rejecting an old (e.g. paused-then-resumed)
    instance that still believes it owns the resource.
    """


class TakeoverTimeoutError(FencingError):
    """Raised when handover cannot finish within the bounded deadline."""


class LeaseExpiredError(FencingError):
    """Raised when renew/heartbeat targets a lease that already expired."""
