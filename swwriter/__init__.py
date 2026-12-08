"""Deterministic single-writer takeover simulation and safety protocol.

The package models a three-node replicated store under clock jitter, message
loss, pauses and network isolation.  The protocol combines monotonic terms
(fencing epochs), quorum log commit and a conservative lease-drain barrier.
"""

from .cluster import Cluster
from .errors import (
    OpIdConflict,
    SafetyViolation,
    TakeoverTimeout,
    WriteRejected,
)
from .types import WriteResult
from .verifier import run_report

__all__ = [
    "Cluster",
    "OpIdConflict",
    "SafetyViolation",
    "TakeoverTimeout",
    "WriteRejected",
    "WriteResult",
    "run_report",
]

__version__ = "1.0.0"
