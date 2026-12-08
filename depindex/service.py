"""Local view gate for an authoritative snapshot source.

The raw index can answer an internally consistent epoch, but it cannot know
whether the source has moved on.  ``IndexService`` tracks the source epoch
and fails local queries while the view is behind.  A successful query is
therefore both internally complete and externally current.
"""

from __future__ import annotations

import threading
from typing import Protocol

from .errors import StaleIndexError
from .index import DeleteResult, DependencyIndex, PutResult, ReconcileResult
from .model import Change, EntitySpec, EntityView


class SnapshotSource(Protocol):
    def load_snapshot(self) -> tuple[int, dict[str, EntitySpec]]:
        """Return (source_epoch, snapshot)."""


class IndexService:
    def __init__(
        self,
        index: DependencyIndex,
        source: SnapshotSource | None = None,
        *,
        applied_epoch: int = 0,
        required_epoch: int = 0,
    ):
        if applied_epoch < 0 or required_epoch < 0:
            raise ValueError("epochs must be non-negative")
        self.index = index
        self.source = source
        self._applied_epoch = applied_epoch
        self._required_epoch = required_epoch
        self._lock = threading.Lock()

    @property
    def applied_epoch(self) -> int:
        with self._lock:
            return self._applied_epoch

    @property
    def required_epoch(self) -> int:
        with self._lock:
            return self._required_epoch

    def advance_source_epoch(self, epoch: int) -> None:
        """Called by an event feed as soon as it knows the source moved."""
        if epoch < 0:
            raise ValueError("source epoch must be non-negative")
        with self._lock:
            self._required_epoch = max(self._required_epoch, epoch)

    def mark_applied(self, epoch: int) -> None:
        """Only for a view known to be a complete source snapshot."""
        if epoch < 0:
            raise ValueError("applied epoch must be non-negative")
        with self._lock:
            self._applied_epoch = max(self._applied_epoch, epoch)

    def sync_from(self, epoch: int, snapshot: dict[str, EntitySpec]) -> ReconcileResult:
        result = self.index.reconcile(snapshot)
        with self._lock:
            self._applied_epoch = max(self._applied_epoch, epoch)
            self._required_epoch = max(self._required_epoch, epoch)
        return result

    def sync(self) -> ReconcileResult:
        if self.source is None:
            raise ValueError("IndexService has no snapshot source")
        epoch, snapshot = self.source.load_snapshot()
        return self.sync_from(epoch, snapshot)

    def _ensure_current(self) -> None:
        with self._lock:
            applied = self._applied_epoch
            required = self._required_epoch
        if applied < required:
            raise StaleIndexError(
                f"local view epoch {applied} is behind source epoch {required}"
            )

    def apply_change(self, change: Change) -> PutResult | DeleteResult:
        return self.index.apply_change(change)

    def lookup(self, key: str) -> EntityView | None:
        self._ensure_current()
        return self.index.lookup(key)

    def direct_parents(self, key: str) -> tuple[str, ...]:
        self._ensure_current()
        return self.index.direct_parents(key)

    def ancestors(self, key: str, **kwargs) -> tuple[str, ...]:
        self._ensure_current()
        return self.index.ancestors(key, **kwargs)

    def ancestors_of(self, version: str, **kwargs) -> tuple[str, ...]:
        self._ensure_current()
        return self.index.ancestors_of(version, **kwargs)
