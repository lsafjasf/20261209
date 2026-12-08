"""Concurrency stress test for ObjectStore garbage collection.

Workload: worker threads create/delete objects and mutate references
while a scanner thread runs GC cycles back to back and a checker thread
continuously verifies that no reachable (in-use) object is missing.

Hard requirements verified:
  1. False deletions of in-use objects: must be exactly 0.
  2. Final waste (unreachable bytes still stored): must be < 5%.

`--impl unsafe` swaps in a deliberately broken GC (no write barrier,
unsynchronized sweep) to prove the harness actually detects the race.
"""

from __future__ import annotations

import argparse
import random
import threading
import time

from object_store import ObjectStore


class UnsafeStore(ObjectStore):
    """Buggy baseline: marks from a root snapshot without a write barrier
    and sweeps whatever the snapshot traversal missed. Objects that become
    reachable mid-scan get reclaimed. Used only to validate the harness.
    """

    def gc_cycle(self, slice_steps: int = 64) -> int:  # noqa: ARG002
        with self._lock:
            snapshot_roots = list(self._roots)
        seen = set()
        stack = snapshot_roots
        while stack:
            oid = stack.pop()
            if oid in seen:
                continue
            seen.add(oid)
            with self._lock:
                obj = self._objects.get(oid)
                refs = list(obj.refs) if obj else []
            stack.extend(refs)
            time.sleep(0)  # widen the race window
        with self._lock:
            reclaimed = 0
            for oid in list(self._objects):
                if oid not in seen:
                    del self._objects[oid]
                    reclaimed += 1
            return reclaimed


class Model:
    """Ground-truth mirror of the store's graph, kept consistent by
    holding `lock` across each (store op, model update) pair."""

    def __init__(self):
        self.lock = threading.Lock()
        self.roots: set[int] = set()
        self.refs: dict[int, set[int]] = {}
        self.known: set[int] = set()

    def reachable(self) -> set[int]:
        seen = set()
        stack = list(self.roots)
        while stack:
            oid = stack.pop()
            if oid in seen or oid not in self.known:
                continue
            seen.add(oid)
            stack.extend(self.refs.get(oid, ()))
        return seen


class Harness:
    def __init__(self, store: ObjectStore, seed: int):
        self.store = store
        self.model = Model()
        self.stop = threading.Event()
        self.false_deletes: list[str] = []
        self.errors: list[str] = []
        self.rng = random.Random(seed)
        self.cycles = 0
        self.reclaimed = 0

    # -- worker operations ---------------------------------------------

    def _random_data(self) -> bytes:
        return bytes(self.rng.randint(64, 1024))

    def op_create_root(self):
        data = self._random_data()
        with self.model.lock:
            oid = self.store.create(data, root=True)
            self.model.roots.add(oid)
            self.model.known.add(oid)
            self.model.refs.setdefault(oid, set())

    def op_create_child(self):
        with self.model.lock:
            parents = list(self.model.reachable())
            if not parents:
                return
            parent = self.rng.choice(parents)
            data = self._random_data()
            try:
                oid = self.store.create_linked(parent, data)
            except KeyError:
                self.false_deletes.append(
                    f"reachable parent {parent} vanished (false delete)"
                )
                return
            self.model.known.add(oid)
            self.model.refs.setdefault(oid, set())
            self.model.refs[parent].add(oid)

    def op_remove_ref(self):
        with self.model.lock:
            edges = [(s, d) for s, ds in self.model.refs.items() for d in ds]
            if not edges:
                return
            src, dst = self.rng.choice(edges)
            try:
                self.store.remove_ref(src, dst)
            except KeyError:
                pass  # src was explicitly deleted; model syncs below
            self.model.refs.get(src, set()).discard(dst)

    def op_remove_root(self):
        with self.model.lock:
            if not self.model.roots:
                return
            oid = self.rng.choice(list(self.model.roots))
            self.store.remove_root(oid)
            self.model.roots.discard(oid)

    def op_delete_garbage(self):
        with self.model.lock:
            garbage = list(self.model.known - self.model.reachable())
            if not garbage:
                return
            oid = self.rng.choice(garbage)
            self.store.delete_object(oid)
            self.model.known.discard(oid)
            self.model.roots.discard(oid)
            self.model.refs.pop(oid, None)
            for ds in self.model.refs.values():
                ds.discard(oid)

    # -- threads ---------------------------------------------------------

    def worker(self):
        ops = [
            (self.op_create_root, 3),
            (self.op_create_child, 4),
            (self.op_remove_ref, 3),
            (self.op_remove_root, 2),
            (self.op_delete_garbage, 3),
        ]
        funcs = [f for f, w in ops for _ in range(w)]
        while not self.stop.is_set():
            self.rng.choice(funcs)()
            time.sleep(self.rng.random() * 0.001)

    def scanner(self):
        while not self.stop.is_set():
            self.reclaimed += self.store.gc_cycle()
            self.cycles += 1

    def checker(self):
        while not self.stop.is_set():
            try:
                self.store.verify_reachable_intact()
            except AssertionError as exc:
                self.false_deletes.append(str(exc))
            time.sleep(0.0005)

    # -- driver ----------------------------------------------------------

    def run(self, duration: float, workers: int):
        for _ in range(8):
            self.op_create_root()
        threads = [threading.Thread(target=self.worker) for _ in range(workers)]
        threads.append(threading.Thread(target=self.scanner))
        threads.append(threading.Thread(target=self.checker))
        for t in threads:
            t.start()
        time.sleep(duration)
        self.stop.set()
        for t in threads:
            t.join()

        # Settle: one final full-scope cycle, then measure.
        self.reclaimed += self.store.gc_cycle()
        self.cycles += 1
        try:
            self.store.verify_reachable_intact()
        except AssertionError as exc:
            self.false_deletes.append(str(exc))

        with self.model.lock:
            expected = self.model.reachable()
        actual = self.store.reachable_ids()
        stats = self.store.stats()

        missing = expected - actual
        phantom = actual - expected
        waste_ratio = (
            stats["waste_bytes"] / stats["total_bytes"]
            if stats["total_bytes"]
            else 0.0
        )

        print(f"gc cycles:            {self.cycles}")
        print(f"objects reclaimed:    {self.reclaimed}")
        print(f"objects remaining:    {stats['objects']}")
        print(f"reachable objects:    {stats['reachable']}")
        print(f"false deletions:      {len(self.false_deletes)}")
        print(f"model/store mismatch: missing={len(missing)} phantom={len(phantom)}")
        print(f"waste bytes:          {stats['waste_bytes']} / {stats['total_bytes']}"
              f" ({waste_ratio:.2%})")

        ok = (
            not self.false_deletes
            and not missing
            and not phantom
            and waste_ratio < 0.05
        )
        if self.false_deletes:
            print("FALSE DELETE sample:", self.false_deletes[0])
        print("RESULT:", "PASS" if ok else "FAIL")
        return ok


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--impl", choices=["safe", "unsafe"], default="safe")
    parser.add_argument("--duration", type=float, default=6.0)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--seed", type=int, default=20261209)
    args = parser.parse_args()

    store = ObjectStore() if args.impl == "safe" else UnsafeStore()
    harness = Harness(store, seed=args.seed)
    ok = harness.run(duration=args.duration, workers=args.workers)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
