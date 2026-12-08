"""Exception hierarchy for the key-rotation subsystem."""


class KeyRotationError(Exception):
    """Base class for every failure raised by this package."""


class UnknownKeyError(KeyRotationError):
    """No key exists for the requested (tenant, version) pair."""


class KeyRevokedError(KeyRotationError):
    """The key version has been revoked and its material zeroized."""


class IsolationViolation(KeyRotationError):
    """A blob is being opened outside the tenant/object context it was sealed in."""


class RotationStateError(KeyRotationError):
    """An operation is invalid for the current rotation state."""


class ResidualObjectsError(KeyRotationError):
    """Revival was blocked because objects still reference the old key."""


class BudgetInfeasibleError(KeyRotationError):
    """The rotation deadline cannot be met with the available bandwidth."""
