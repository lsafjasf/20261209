"""Immutable value objects used by the dependency index."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class ChangeKind(str, Enum):
    PUT = "put"
    DELETE = "delete"


@dataclass(frozen=True, slots=True)
class EntitySpec:
    """One immutable object version.

    ``version`` identifies the object incarnation, never merely its name.
    A file rewritten in place, or an object key reused after deletion, must
    use a fresh ``version`` value.  Reusing a token for different content is
    rejected instead of merged.
    """

    key: str
    version: str
    parents: tuple[str, ...] = ()
    generation: int | None = None
    digest: str | None = None


@dataclass(frozen=True, slots=True)
class EntityView:
    key: str
    version: str
    parents: tuple[str, ...]
    generation: int
    digest: str | None
    live: bool


@dataclass(frozen=True, slots=True)
class Change:
    """An ordered source change, safe to replay more than once."""

    kind: ChangeKind
    key: str
    generation: int
    version: str | None = None
    parents: tuple[str, ...] = ()
    digest: str | None = None


@dataclass(frozen=True, slots=True)
class IntegrityReport:
    """Counters produced by a verification pass.

    The hard contract is that ``missing_ancestors`` and ``merged_entities``
    are both zero.  Other fields describe structural problems that caused a
    failed verification or a fail-closed query.
    """

    checked_keys: int = 0
    missing_ancestors: int = 0
    merged_entities: int = 0
    missing_keys: int = 0
    extra_keys: int = 0
    query_failures: int = 0
    dangling_edges: int = 0
    duplicate_identities: int = 0
    stale_generations: int = 0

    @property
    def ok(self) -> bool:
        return (
            self.missing_ancestors == 0
            and self.merged_entities == 0
            and self.missing_keys == 0
            and self.extra_keys == 0
            and self.query_failures == 0
            and self.dangling_edges == 0
            and self.duplicate_identities == 0
            and self.stale_generations == 0
        )
