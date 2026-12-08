"""Event model for out-of-order, possibly duplicated event streams.

Every event targets one key and carries:
  * ``event_id``: globally unique, stable identity used for exact dedup. The
    same event re-delivered after a crash keeps the same id, so re-application
    can be detected reliably.
  * ``version``: per-key monotonic ordering token (event/sequence timestamp).
    The current value of a key is the value of the applied event with the
    highest version, regardless of arrival order. A tie is broken by
    ``event_id`` so the result is deterministic.
  * ``value``: the payload to install when the event wins the merge.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class IngestResult(Enum):
    """Outcome of feeding one event to the merge engine."""

    APPLIED = "applied"
    """The event changed (or first set) the key's current value."""

    SUPPRESSED = "suppressed"
    """New, unique event, but an older/higher version already won; no rollback."""

    DUPLICATE = "duplicate"
    """The event id was already applied; it is never applied twice."""


@dataclass(frozen=True, slots=True)
class Event:
    event_id: str
    key: str
    version: int
    value: Any

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id:
            raise ValueError("event_id must be a non-empty str")
        if not isinstance(self.key, str) or not self.key:
            raise ValueError("key must be a non-empty str")
        if not isinstance(self.version, int) or isinstance(self.version, bool):
            raise TypeError("version must be an int")


def dominates(left: Event, right: Event) -> bool:
    """Return True if ``left`` must win over ``right`` for the same key.

    Higher version always wins; on an exact version tie the larger event id
    wins, which keeps the merged value deterministic under every permutation
    of the input.
    """
    if left.version != right.version:
        return left.version > right.version
    return left.event_id > right.event_id
