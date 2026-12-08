"""Slot-based routing: deterministic hashing, immutable routing tables,
minimal-move assignment planners and the epoch metadata coordinator.

The central correctness rule is that a :class:`RoutingTable` is immutable and
published as a single atomic reference swap. Clients may cache any snapshot;
every snapshot maps each slot to exactly one owner that has (or is about to
have, after the migration barrier) the complete slot state.
"""

from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

FNV_OFFSET_64 = 0xCBF29CE484222325
FNV_PRIME_64 = 0x100000001B3
MASK_64 = 0xFFFFFFFFFFFFFFFF

DEFAULT_SLOT_COUNT = 1024


def fnv1a64(data: str | bytes) -> int:
    """Stable 64-bit FNV-1a hash (same value on every run / machine)."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    h = FNV_OFFSET_64
    for byte in data:
        h ^= byte
        h = (h * FNV_PRIME_64) & MASK_64
    return h


def stable_hash64(*parts: str) -> int:
    """Deterministic well-mixed 64-bit hash from string parts.

    FNV-1a is kept for diagnostics, but HRW weights and slot placement use this
    SHA-256 derived value because FNV's weak avalanche on short, heavily
    shared-prefix inputs produced structurally skewed HRW winners.
    """
    digest = hashlib.sha256("\x1f".join(parts).encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big")


def slot_for_key(key: str, slot_count: int = DEFAULT_SLOT_COUNT) -> int:
    return stable_hash64("slot", key) % slot_count


@dataclass(frozen=True)
class RoutingTable:
    """Immutable routing snapshot.

    ``owners[slot]`` is the node id that owns the slot at this epoch.
    """

    epoch: int
    owners: tuple[str, ...]
    slot_count: int = DEFAULT_SLOT_COUNT
    published_at: float = 0.0

    def owner_for_slot(self, slot: int) -> str:
        if not 0 <= slot < self.slot_count:
            raise IndexError(f"slot {slot} out of range [0, {self.slot_count})")
        return self.owners[slot]

    def owner_for_key(self, key: str) -> str:
        return self.owners[slot_for_key(key, self.slot_count)]

    def moved_slots_from(self, previous: "RoutingTable") -> dict[int, tuple[str, str]]:
        """Return ``{slot: (old_owner, new_owner)}`` for changed slots."""
        moved: dict[int, tuple[str, str]] = {}
        for slot, new_owner in enumerate(self.owners):
            old_owner = previous.owners[slot]
            if old_owner != new_owner:
                moved[slot] = (old_owner, new_owner)
        return moved


Planner = Callable[[Sequence[str], int], Sequence[str]]


def hrw_plan(nodes: Sequence[str], slot_count: int = DEFAULT_SLOT_COUNT) -> tuple[str, ...]:
    """Highest-Random-Weight assignment.

    Each slot is assigned to the node with the largest deterministic weight
    ``hash(node_id, slot)``. Adding/removing a node only reassigns the slots
    for which the membership change alters the winner (roughly ``S/N`` slots),
    and the result is balanced and independent of insertion order.
    """
    if not nodes:
        raise ValueError("hrw_plan requires at least one node")
    ordered = tuple(sorted(nodes))
    owners: list[str] = []
    for slot in range(slot_count):
        best_node = ordered[0]
        best_weight = -1
        for node_id in ordered:
            weight = stable_hash64("hrw", node_id, str(slot))
            if weight > best_weight or (weight == best_weight and node_id > best_node):
                best_weight = weight
                best_node = node_id
        owners.append(best_node)
    return tuple(owners)


def range_plan(nodes: Sequence[str], slot_count: int = DEFAULT_SLOT_COUNT) -> tuple[str, ...]:
    """Contiguous equal ranges; handy for deterministic tests."""
    if not nodes:
        raise ValueError("range_plan requires at least one node")
    ordered = tuple(nodes)
    owners = [""] * slot_count
    for index, node_id in enumerate(ordered):
        start = (index * slot_count) // len(ordered)
        end = ((index + 1) * slot_count) // len(ordered)
        for slot in range(start, end):
            owners[slot] = node_id
    return tuple(owners)


def explicit_plan(assignment: dict[int, str], slot_count: int = DEFAULT_SLOT_COUNT,
                  default: str | None = None) -> tuple[str, ...]:
    """Build an owners tuple from an explicit ``{slot: node}`` map."""
    owners = [default or ""] * slot_count
    for slot, node_id in assignment.items():
        owners[slot] = node_id
    if any(not owner for owner in owners):
        raise ValueError("explicit_plan leaves slots unassigned")
    return tuple(owners)


class MetadataCoordinator:
    """Owns the current immutable routing table and the epoch counter.

    Publication is a single reference assignment under a short lock; readers
    fetch the immutable snapshot without taking the lock.
    """

    def __init__(self, initial: RoutingTable):
        self._lock = threading.RLock()
        self._table = initial
        self._history: dict[int, RoutingTable] = {initial.epoch: initial}

    def current(self) -> RoutingTable:
        return self._table

    def table_at(self, epoch: int) -> RoutingTable:
        return self._history[epoch]

    def publish_owners(self, owners: Sequence[str]) -> RoutingTable:
        with self._lock:
            epoch = self._table.epoch + 1
            table = RoutingTable(
                epoch=epoch,
                owners=tuple(owners),
                slot_count=self._table.slot_count,
                published_at=time.perf_counter(),
            )
            self._table = table
            self._history[epoch] = table
            return table

    def publish_slot(self, slot: int, owner: str) -> RoutingTable:
        """Publish a new table identical to the current one except one slot."""
        with self._lock:
            owners = list(self._table.owners)
            owners[slot] = owner
            epoch = self._table.epoch + 1
            table = RoutingTable(
                epoch=epoch,
                owners=tuple(owners),
                slot_count=self._table.slot_count,
                published_at=time.perf_counter(),
            )
            self._table = table
            self._history[epoch] = table
            return table

    def history_size(self) -> int:
        return len(self._history)
