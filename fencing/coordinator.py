"""Lease coordinator implementing safe ownership handover.

Protocol
--------
Each resource has at most one active lease. Every lease grant carries a
strictly increasing **fencing token**. The resource layer (see
``fencing.resource``) rejects any write whose token is not the latest one
it has observed, so an old instance that was paused and later resumes can
never write again once a new owner was granted: its token is stale.

Takeover (``acquire`` by a different instance) supports two modes:

* ``force=False`` — the new owner waits for the old lease to expire. The
  wait is bounded by ``max_wait`` (default 5 s); it never blocks without
  a deadline.
* ``force=True`` — the old lease is revoked immediately. The old token is
  still superseded, so subsequent old-instance writes are fenced.

Safety invariants (both counters must stay 0):

* No double ownership: two distinct instances can never hold overlapping
  active leases on the same resource.
* No unauthorized write: every accepted write must carry the current
  token of the current lease holder.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass

from .clock import ManualClock, MonotonicClock
from .errors import LeaseExpiredError, TakeoverTimeoutError


@dataclass(frozen=True)
class Lease:
    """A granted ownership lease.

    ``token`` is the monotonically increasing fencing token that must be
    presented on every write. ``expires_at`` is in clock units.
    """

    resource: str
    holder: str
    token: int
    expires_at: float

    def valid_at(self, now: float) -> bool:
        return now < self.expires_at


class LeaseCoordinator:
    """In-memory coordinator; one instance per resource set.

    A real deployment would back this with etcd/ZooKeeper/Redis with the
    same compare-and-swap semantics on (holder, token, expiry).
    """

    #: Hard upper bound for waiting on an old lease to expire.
    DEFAULT_MAX_TAKEOVER_WAIT = 5.0

    def __init__(
        self,
        lease_ttl: float,
        clock: MonotonicClock | ManualClock | None = None,
    ) -> None:
        if lease_ttl <= 0:
            raise ValueError("lease_ttl must be positive")
        self.lease_ttl = lease_ttl
        self.clock = clock or MonotonicClock()
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._leases: dict[str, Lease] = {}
        self._next_token = 1

    # ------------------------------------------------------------------ #
    # Internal helpers (caller holds the lock)
    # ------------------------------------------------------------------ #
    def _expire_if_needed(self, resource: str) -> None:
        lease = self._leases.get(resource)
        if lease is not None and not lease.valid_at(self.clock.now()):
            del self._leases[resource]
            self._cond.notify_all()

    def _mint_token(self) -> int:
        token = self._next_token
        self._next_token += 1
        return token

    # ------------------------------------------------------------------ #
    # Read-side queries
    # ------------------------------------------------------------------ #
    def current_lease(self, resource: str) -> Lease | None:
        """Return the currently active lease, or ``None`` if free."""
        with self._lock:
            self._expire_if_needed(resource)
            return self._leases.get(resource)

    def current_token(self, resource: str) -> int:
        """Return the active fencing token, or 0 when the resource is free."""
        lease = self.current_lease(resource)
        return lease.token if lease is not None else 0

    def is_valid_token(self, resource: str, token: int) -> bool:
        """True iff ``token`` belongs to the currently active lease."""
        with self._lock:
            self._expire_if_needed(resource)
            lease = self._leases.get(resource)
            return lease is not None and lease.token == token

    # ------------------------------------------------------------------ #
    # Lease lifecycle
    # ------------------------------------------------------------------ #
    def acquire(
        self,
        resource: str,
        holder: str,
        *,
        force: bool = False,
        max_wait: float | None = None,
        poll_interval: float = 0.01,
    ) -> Lease:
        """Acquire exclusive ownership of ``resource`` for ``holder``.

        Re-acquisition by the same holder (e.g. after a transient network
        blip) mints a new token but never waits. A different holder waits
        for expiry unless ``force`` revokes the old lease immediately.
        Raises ``TakeoverTimeoutError`` if the bounded wait elapses.
        """
        deadline = self.clock.now() + (
            max_wait
            if max_wait is not None
            else self.DEFAULT_MAX_TAKEOVER_WAIT
        )
        # Real-time backstop: even when the injected test clock never
        # advances (or in production under clock stalls), the wait can
        # never run past the bounded deadline.
        wall_deadline = time.monotonic() + (
            max_wait
            if max_wait is not None
            else self.DEFAULT_MAX_TAKEOVER_WAIT
        )
        with self._lock:
            while True:
                self._expire_if_needed(resource)
                lease = self._leases.get(resource)
                if lease is None or lease.holder == holder or force:
                    granted = Lease(
                        resource=resource,
                        holder=holder,
                        token=self._mint_token(),
                        expires_at=self.clock.now() + self.lease_ttl,
                    )
                    self._leases[resource] = granted
                    self._cond.notify_all()
                    return granted
                remaining = deadline - self.clock.now()
                wall_remaining = wall_deadline - time.monotonic()
                if remaining <= 0 or wall_remaining <= 0:
                    raise TakeoverTimeoutError(
                        f"resource {resource!r} still held by {lease.holder!r} "
                        f"after bounded wait"
                    )
                self._cond.wait(
                    min(remaining, wall_remaining, poll_interval)
                )

    def renew(self, resource: str, holder: str, token: int) -> Lease:
        """Extend the lease while the caller still owns it.

        Raises ``LeaseExpiredError`` if the lease was lost (expired or
        revoked by a forced takeover), so the caller learns it must stop
        writing instead of silently continuing with a stale token.
        """
        with self._lock:
            self._expire_if_needed(resource)
            lease = self._leases.get(resource)
            if (
                lease is None
                or lease.holder != holder
                or lease.token != token
            ):
                raise LeaseExpiredError(
                    f"{holder!r} no longer owns {resource!r}"
                )
            renewed = Lease(
                resource=resource,
                holder=holder,
                token=token,
                expires_at=self.clock.now() + self.lease_ttl,
            )
            self._leases[resource] = renewed
            return renewed

    def release(self, resource: str, holder: str, token: int) -> None:
        """Release the lease; only the matching owner can release it."""
        with self._lock:
            lease = self._leases.get(resource)
            if (
                lease is not None
                and lease.holder == holder
                and lease.token == token
            ):
                del self._leases[resource]
                self._cond.notify_all()

    def wake(self) -> None:
        """Wake waiters after advancing a ``ManualClock`` in tests."""
        with self._lock:
            self._cond.notify_all()
