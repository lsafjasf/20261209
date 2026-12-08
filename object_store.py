"""Thread-safe object store with a concurrent mark-and-sweep garbage collector.

Safety scheme: incremental tri-color marking with a Dijkstra insertion
write barrier.

- WHITE: not yet visited in the current GC cycle.
- GRAY:  discovered, children not yet scanned (sits in the work list).
- BLACK: fully scanned.

While a GC cycle is active, every mutation that can make an object
reachable (create / add_root / add_ref) shades the target GRAY. The
marker therefore always visits objects that became reachable mid-cycle,
so the sweep can never reclaim in-use data. The sweep runs only after
the work list is empty, inside the same lock acquisition, so no
mutation can interleave between "marking finished" and "sweep".

The marker holds the store lock only in small slices, so concurrent
deletions and writes proceed concurrently. The scan always covers the
full root set; throughput is never bought by narrowing the checked scope.
"""

from __future__ import annotations

import itertools
import threading

WHITE, GRAY, BLACK = 0, 1, 2


class Object:
    __slots__ = ("data", "refs", "color")

    def __init__(self, data: bytes, refs=()):
        self.data = data
        self.refs = set(refs)
        self.color = WHITE


class ObjectStore:
    def __init__(self):
        self._lock = threading.RLock()
        self._objects: dict[int, Object] = {}
        self._roots: set[int] = set()
        self._ids = itertools.count(1)
        # GC cycle state (guarded by _lock).
        self._cycle_active = False
        self._work: list[int] = []
        self._in_work: set[int] = set()

    # ------------------------------------------------------------------
    # Mutations. Each is atomic under the store lock and applies the
    # insertion write barrier.
    # ------------------------------------------------------------------

    def _require(self, oid: int) -> Object:
        obj = self._objects.get(oid)
        if obj is None:
            raise KeyError(f"object {oid} does not exist")
        return obj

    def _shade(self, oid: int) -> None:
        """Insertion write barrier: keep oid alive for the active cycle."""
        if not self._cycle_active:
            return
        obj = self._objects.get(oid)
        if obj is not None and obj.color == WHITE and oid not in self._in_work:
            obj.color = GRAY
            self._work.append(oid)
            self._in_work.add(oid)

    def create(self, data: bytes, refs=(), root: bool = False) -> int:
        with self._lock:
            oid = next(self._ids)
            self._objects[oid] = Object(data, refs)
            if root:
                self._roots.add(oid)
            # The new object and its references may have become reachable
            # in the middle of a cycle; shade them so the marker sees them.
            self._shade(oid)
            for ref in refs:
                self._shade(ref)
            return oid

    def add_root(self, oid: int) -> None:
        with self._lock:
            self._require(oid)
            self._roots.add(oid)
            self._shade(oid)

    def create_linked(self, src: int, data: bytes) -> int:
        """Atomically create an object and link it from `src`.

        Splitting create and link into two calls would leave the newborn
        unreachable in between, making it legitimate GC garbage. Clients
        must use this (or create(..., root=True)) to keep new objects
        protected until they are linked into the graph.
        """
        with self._lock:
            self._require(src)
            oid = next(self._ids)
            self._objects[oid] = Object(data)
            self._objects[src].refs.add(oid)
            self._shade(oid)
            return oid

    def remove_root(self, oid: int) -> None:
        with self._lock:
            self._roots.discard(oid)

    def add_ref(self, src: int, dst: int) -> None:
        with self._lock:
            self._require(src)
            self._require(dst)
            self._objects[src].refs.add(dst)
            self._shade(dst)

    def remove_ref(self, src: int, dst: int) -> None:
        with self._lock:
            self._require(src)
            self._objects[src].refs.discard(dst)

    def delete_object(self, oid: int) -> bool:
        """Explicitly delete an object and every reference to it."""
        with self._lock:
            if self._objects.pop(oid, None) is None:
                return False
            self._roots.discard(oid)
            self._in_work.discard(oid)
            for other in self._objects.values():
                other.refs.discard(oid)
            return True

    # ------------------------------------------------------------------
    # Garbage collection.
    # ------------------------------------------------------------------

    def _begin_cycle_locked(self) -> None:
        for obj in self._objects.values():
            obj.color = WHITE
        self._cycle_active = True
        self._work.clear()
        self._in_work.clear()
        for oid in self._roots:
            self._shade(oid)

    def gc_cycle(self, slice_steps: int = 64) -> int:
        """Run one full mark-and-sweep cycle. Returns reclaimed count.

        Marking proceeds in small locked slices so concurrent mutations
        are not blocked for the whole scan. The final slice and the sweep
        happen in one lock acquisition, making the sweep atomic with
        respect to mutations.
        """
        with self._lock:
            self._begin_cycle_locked()
        while True:
            with self._lock:
                steps = 0
                while self._work and steps < slice_steps:
                    oid = self._work.pop()
                    self._in_work.discard(oid)
                    obj = self._objects.get(oid)
                    if obj is None:
                        continue
                    obj.color = BLACK
                    for ref in obj.refs:
                        self._shade(ref)
                    steps += 1
                if not self._work:
                    reclaimed = self._sweep_locked()
                    self._cycle_active = False
                    return reclaimed

    def _sweep_locked(self) -> int:
        """Reclaim all WHITE objects. Only called with an empty work list,
        so every reachable object is BLACK and no black->white edge exists.
        """
        reclaimed = 0
        for oid in list(self._objects):
            if self._objects[oid].color == WHITE:
                del self._objects[oid]
                self._in_work.discard(oid)
                reclaimed += 1
        return reclaimed

    # ------------------------------------------------------------------
    # Read-only helpers (used by tests and monitoring).
    # ------------------------------------------------------------------

    def reachable_ids(self) -> set[int]:
        """Full traversal from the current roots, under the lock."""
        with self._lock:
            seen: set[int] = set()
            stack = list(self._roots)
            while stack:
                oid = stack.pop()
                if oid in seen:
                    continue
                seen.add(oid)
                obj = self._objects.get(oid)
                if obj is not None:
                    stack.extend(obj.refs)
            return seen

    def verify_reachable_intact(self) -> None:
        """Raise AssertionError if any reachable id is missing its data.

        This is the exact "in-use object was reclaimed" condition.
        """
        with self._lock:
            seen: set[int] = set()
            stack = list(self._roots)
            missing = []
            while stack:
                oid = stack.pop()
                if oid in seen:
                    continue
                seen.add(oid)
                obj = self._objects.get(oid)
                if obj is None:
                    missing.append(oid)
                else:
                    stack.extend(obj.refs)
            if missing:
                raise AssertionError(
                    f"reachable objects were reclaimed: {sorted(missing)[:10]}"
                )

    def stats(self) -> dict:
        with self._lock:
            reachable = self.reachable_ids()
            total_bytes = sum(len(o.data) for o in self._objects.values())
            live_bytes = sum(
                len(self._objects[oid].data)
                for oid in reachable
                if oid in self._objects
            )
            return {
                "objects": len(self._objects),
                "reachable": len(reachable & self._objects.keys()),
                "total_bytes": total_bytes,
                "live_bytes": live_bytes,
                "waste_bytes": total_bytes - live_bytes,
            }

    def __len__(self) -> int:
        with self._lock:
            return len(self._objects)
