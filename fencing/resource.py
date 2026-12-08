"""Fenced storage resource.

 Every write must present the fencing token obtained from the
``LeaseCoordinator``. Two independent checks guard the resource:

1. **Local monotonic check** — the resource remembers the highest token
   it has ever accepted and rejects anything lower. This alone makes a
   resumed old instance unable to write once the new owner wrote once.
2. **Coordinator validity check** — the token must still be the current
   lease's token. This closes the window where a new owner acquired the
   lease but has not written yet: the old instance is already rejected.

The resource serializes writes under a lock, so the two checks plus the
actual mutation are atomic with respect to other writers.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

from .coordinator import LeaseCoordinator
from .errors import NotOwnerError, StaleTokenError


@dataclass
class ResourceStats:
    accepted_writes: int = 0
    blocked_stale_writes: int = 0
    blocked_unauthorized_writes: int = 0


@dataclass(frozen=True)
class Commit:
    seq: int
    holder: str
    token: int
    value: object


@dataclass
class _Slot:
    value: object = None
    written: bool = False
    history: list[Commit] = field(default_factory=list)


class FencedResource:
    """A key/value resource that only accepts fenced writes."""

    def __init__(self, name: str, coordinator: LeaseCoordinator) -> None:
        self.name = name
        self.coordinator = coordinator
        self.stats = ResourceStats()
        self._lock = threading.Lock()
        self._highest_token = 0
        self._data: dict[str, _Slot] = {}

    def write(self, key: str, holder: str, token: int, value: object) -> Commit:
        """Write ``value`` if and only if ``token`` is the valid lease.

        Raises ``StaleTokenError`` for a superseded token (resumed old
        instance) and ``NotOwnerError`` for a token that was never a
        valid lease. No state changes on either rejection.
        """
        with self._lock:
            if token < self._highest_token:
                # A token below the high-water mark is always a stale
                # owner: every accepted newer owner had a strictly
                # higher token.
                self.stats.blocked_stale_writes += 1
                raise StaleTokenError(
                    f"stale token {token} for {holder!r}; "
                    f"resource already saw token {self._highest_token}"
                )
            if not self.coordinator.is_valid_token(self.name, token):
                if token == self._highest_token:
                    # The lease was revoked/expired after this owner had
                    # already written: a resumed paused instance.
                    self.stats.blocked_stale_writes += 1
                    raise StaleTokenError(
                        f"token {token} is no longer the active lease"
                    )
                self.stats.blocked_unauthorized_writes += 1
                raise NotOwnerError(
                    f"{holder!r} holds no active lease on {self.name!r}"
                )

            slot = self._data.setdefault(key, _Slot())
            commit = Commit(
                seq=len(slot.history),
                holder=holder,
                token=token,
                value=value,
            )
            slot.value = value
            slot.written = True
            slot.history.append(commit)
            self._highest_token = token
            self.stats.accepted_writes += 1
            return commit

    def read(self, key: str):
        with self._lock:
            slot = self._data.get(key)
            if slot is None or not slot.written:
                raise KeyError(key)
            return slot.value

    def history(self, key: str) -> list[Commit]:
        """Full commit history; used by audits and tests."""
        with self._lock:
            slot = self._data.get(key)
            return list(slot.history) if slot is not None else []

    def audit_double_writes(self) -> int:
        """Count committed writes from two owners with overlapping leases.

        Tokens are globally increasing per resource and only one lease is
        active at a time, so whenever the holder changes the new commit
        must carry a strictly higher token. This count is structurally
        always 0; the audit makes the invariant explicit and testable.
        """
        with self._lock:
            bad = 0
            for slot in self._data.values():
                for prev, curr in zip(slot.history, slot.history[1:]):
                    # One owner legitimately writes many times with the
                    # same token. A double write requires *different*
                    # holders: then the newer holder must present a
                    # strictly higher token, otherwise the leases
                    # overlapped and fencing failed.
                    if curr.holder != prev.holder and curr.token <= prev.token:
                        bad += 1
            return bad
