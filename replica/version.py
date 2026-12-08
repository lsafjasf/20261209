"""Causal versions and deterministic conflict resolution."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, FrozenSet, Mapping, Tuple

from .errors import InvalidMutation, ManifestConflict


Context = FrozenSet[Tuple[str, int]]


def normalize_context(context: Mapping[str, int] | Context) -> Context:
    if isinstance(context, frozenset):
        pairs = context
    elif hasattr(context, "items"):
        pairs = tuple(context.items())
    else:
        pairs = tuple(context)
    normalized = {str(node): int(counter) for node, counter in pairs}
    if not normalized or any(counter < 0 for counter in normalized.values()):
        raise InvalidMutation("version context must contain non-negative counters")
    return frozenset(normalized.items())


def context_map(context: Context) -> Dict[str, int]:
    return dict(context)


def merge_context(left: Context, right: Context) -> Context:
    merged = context_map(left)
    for node, counter in right:
        merged[node] = max(merged.get(node, 0), counter)
    return normalize_context(merged)


def dominates(left: Context, right: Context) -> bool:
    left_map = context_map(left)
    right_map = context_map(right)
    return all(left_map.get(node, 0) >= counter for node, counter in right_map.items())


def strictly_dominates(left: Context, right: Context) -> bool:
    return left != right and dominates(left, right)


@dataclass(frozen=True)
class Version:
    """A dotted causal version.

    ``context`` captures everything the writer had observed. ``writer`` and
    ``counter`` form the dot identifying this exact mutation.
    """

    context: Context
    writer: str
    counter: int

    @classmethod
    def from_json(cls, value: Mapping[str, object]) -> "Version":
        return cls(
            context=normalize_context(value["context"]),  # type: ignore[arg-type]
            writer=str(value["writer"]),
            counter=int(value["counter"]),
        )

    def to_json(self) -> Dict[str, object]:
        return {
            "context": context_map(self.context),
            "writer": self.writer,
            "counter": self.counter,
        }

    def with_context(self, context: Context) -> "Version":
        return Version(context=context, writer=self.writer, counter=self.counter)

    def same_mutation(self, other: "Version") -> bool:
        return self.writer == other.writer and self.counter == other.counter

    def order_key(self) -> Tuple[str, int]:
        return self.writer, self.counter


@dataclass(frozen=True)
class Record:
    key: str
    version: Version
    deleted: bool
    size: int = 0
    chunk_size: int = 0
    chunks: Tuple[str, ...] = field(default_factory=tuple)
    content_hash: str = ""

    @classmethod
    def from_json(cls, value: Mapping[str, object]) -> "Record":
        deleted = bool(value["deleted"])
        chunks = tuple(str(item) for item in value.get("chunks", ()))  # type: ignore[arg-type]
        size = int(value.get("size", 0))
        if deleted and (size != 0 or chunks):
            raise InvalidMutation("tombstone must not carry payload")
        if not deleted and size < 0:
            raise InvalidMutation("negative object size")
        return cls(
            key=str(value["key"]),
            version=Version.from_json(value["version"]),  # type: ignore[arg-type]
            deleted=deleted,
            size=size,
            chunk_size=int(value.get("chunk_size", 0)),
            chunks=chunks,
            content_hash=str(value.get("content_hash", "")),
        )

    def to_json(self) -> Dict[str, object]:
        payload: Dict[str, object] = {
            "key": self.key,
            "version": self.version.to_json(),
            "deleted": self.deleted,
        }
        if not self.deleted:
            payload.update(
                {
                    "size": self.size,
                    "chunk_size": self.chunk_size,
                    "chunks": list(self.chunks),
                    "content_hash": self.content_hash,
                }
            )
        return payload


def incoming_wins(local: Record | None, incoming: Record) -> bool:
    """Return whether ``incoming`` should determine the visible value.

    Causal descendants always win. Concurrent writers use delete-wins, then a
    deterministic total order so every replica makes the same choice.
    """

    if local is None:
        return True
    if incoming.version.same_mutation(local.version):
        if incoming.deleted == local.deleted and (
            incoming.content_hash == local.content_hash
            and incoming.chunks == local.chunks
            and incoming.size == local.size
            and incoming.chunk_size == local.chunk_size
        ):
            return False
        raise ManifestConflict(f"same mutation has different payload for {incoming.key}")
    if strictly_dominates(incoming.version.context, local.version.context):
        return True
    if strictly_dominates(local.version.context, incoming.version.context):
        return False
    if incoming.deleted != local.deleted:
        return incoming.deleted
    return incoming.version.order_key() > local.version.order_key()


def merge_records(local: Record | None, incoming: Record) -> Record:
    """Resolve two records and merge their causal contexts."""

    if local is None:
        return incoming
    winner = incoming if incoming_wins(local, incoming) else local
    context = merge_context(local.version.context, incoming.version.context)
    return Record(
        key=winner.key,
        version=winner.version.with_context(context),
        deleted=winner.deleted,
        size=winner.size,
        chunk_size=winner.chunk_size,
        chunks=winner.chunks,
        content_hash=winner.content_hash,
    )
