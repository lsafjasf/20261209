"""Online key-rotation subsystem with tenant isolation and bounded re-encryption.

Design goals (see docs/DESIGN.md):

* Reads and writes never fail because of a rotation in progress.
* Old key material stays usable for decryption until every object has moved.
* Re-encryption runs in the background, capped to a bandwidth reservation and
  adaptively throttled against foreground tail latency.
* Key revocation happens only after a zero-residual check, and key bytes are
  zeroized afterwards.
* Tenants are cryptographically isolated: a blob sealed for one tenant can
  never be opened with another tenant's key.
"""

from .errors import (
    BudgetInfeasibleError,
    IsolationViolation,
    KeyRevokedError,
    KeyRotationError,
    ResidualObjectsError,
    RotationStateError,
    UnknownKeyError,
)

__all__ = [
    "BudgetInfeasibleError",
    "IsolationViolation",
    "KeyRevokedError",
    "KeyRotationError",
    "ResidualObjectsError",
    "RotationStateError",
    "UnknownKeyError",
]
