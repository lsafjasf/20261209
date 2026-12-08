"""Concurrent replacement must publish an all-old or all-new identity."""

from __future__ import annotations

import threading
import time
import unittest

from depindex import DependencyIndex, EntitySpec, EntityNotFound


class TestConcurrentReplacement(unittest.TestCase):
    def test_queries_never_observe_merged_ancestry(self) -> None:
        index = DependencyIndex()
        self.addCleanup(index.close)
        index.put(EntitySpec("root-a", "a@1", generation=1))
        index.put(EntitySpec("root-b", "b@1", generation=1))
        index.put(
            EntitySpec("hot", "hot@0", ("a@1",), generation=1)
        )

        allowed = {
            frozenset({"a@1"}),
            frozenset({"b@1"}),
            frozenset(),
        }
        failures: list[BaseException] = []
        stop = threading.Event()
        seen_versions: set[str] = set()
        seen_lock = threading.Lock()

        def reader() -> None:
            try:
                while not stop.is_set():
                    try:
                        view = index.lookup("hot")
                        if view is None:
                            continue
                        ancestors = index.ancestors("hot")
                        if frozenset(ancestors) not in allowed:
                            raise AssertionError(
                                f"merged ancestry: {view.version} -> {ancestors}"
                            )
                        with seen_lock:
                            seen_versions.add(view.version)
                    except EntityNotFound:
                        pass
            except BaseException as exc:  # noqa: BLE001 - surfaced in main thread
                failures.append(exc)

        threads = [threading.Thread(target=reader) for _ in range(4)]
        for thread in threads:
            thread.start()
        try:
            for step in range(1, 301):
                if step % 20 == 0:
                    index.put(
                        EntitySpec(
                            "hot", f"hot-{step}", (), generation=step + 1
                        )
                    )
                else:
                    root = "a@1" if step % 2 else "b@1"
                    index.put(
                        EntitySpec(
                            "hot", f"hot-{step}", (root,), generation=step + 1
                        )
                    )
                if step % 50 == 0:
                    time.sleep(0.01)
                else:
                    time.sleep(0.0005)
        finally:
            stop.set()
            for thread in threads:
                thread.join(2.0)
        self.assertFalse(failures, failures)
        self.assertGreater(len(seen_versions), 20)


if __name__ == "__main__":
    unittest.main()
