"""Fencing-based exclusive-ownership handover.

Guarantees:

* zero double writes — two instances can never both commit while their
  leases overlap (monotonic fencing tokens checked by the resource);
* zero unauthorized writes — every accepted write carries the current
  lease token validated against the coordinator;
* bounded handover — waiting for an old lease to expire is capped at
  ``LeaseCoordinator.DEFAULT_MAX_TAKEOVER_WAIT`` (5 seconds), and a
  forced takeover returns immediately;
* no infinite blocking — the takeover wait always has a deadline.
"""

from .clock import ManualClock, MonotonicClock
from .coordinator import Lease, LeaseCoordinator
from .errors import (
    FencingError,
    LeaseExpiredError,
    NotOwnerError,
    StaleTokenError,
    TakeoverTimeoutError,
)
from .instance import Instance
from .resource import Commit, FencedResource, ResourceStats

__all__ = [
    "ManualClock",
    "MonotonicClock",
    "Lease",
    "LeaseCoordinator",
    "FencingError",
    "LeaseExpiredError",
    "NotOwnerError",
    "StaleTokenError",
    "TakeoverTimeoutError",
    "Instance",
    "Commit",
    "FencedResource",
    "ResourceStats",
]
