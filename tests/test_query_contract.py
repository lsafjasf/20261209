"""A successful query is complete; an uncertain query fails."""

from __future__ import annotations

import time
import unittest

from depindex import (
    DependencyIndex,
    EntitySpec,
    QueryTimeout,
    StaleIndexError,
    UnknownDependency,
)


def chain(n: int) -> list[EntitySpec]:
    return [
        EntitySpec(
            f"k{i}",
            f"n{i}",
            (f"n{i - 1}",) if i else (),
            generation=1,
        )
        for i in range(n)
    ]


class TestQueryContract(unittest.TestCase):
    def setUp(self) -> None:
        self.index = DependencyIndex(query_budget_ms=250)
        self.addCleanup(self.index.close)

    def test_deep_query_fails_closed_within_budget(self) -> None:
        tight = DependencyIndex(query_budget_ms=20)
        self.addCleanup(tight.close)
        tight.bulk_load(chain(100_000))
        started = time.monotonic()
        with self.assertRaises(QueryTimeout):
            tight.ancestors("k99999")
        elapsed = time.monotonic() - started
        self.assertLessEqual(elapsed, 0.100, elapsed)

    def test_shallow_query_in_large_graph_is_complete(self) -> None:
        self.index.bulk_load(chain(300_000))
        ancestors = self.index.ancestors("k1000")
        self.assertEqual(len(ancestors), 1000)
        self.assertEqual(set(ancestors), {f"n{i}" for i in range(1000)})

    def test_min_epoch_is_enforced(self) -> None:
        self.index.bulk_load(chain(10))
        self.assertEqual(self.index.epoch, 1)
        with self.assertRaises(StaleIndexError):
            self.index.ancestors("k9", min_epoch=2)

    def test_bulk_load_rejects_non_topological_snapshot(self) -> None:
        with self.assertRaises(UnknownDependency):
            self.index.bulk_load(
                [
                    EntitySpec("child", "child@1", ("parent@1",)),
                    EntitySpec("parent", "parent@1"),
                ]
            )


if __name__ == "__main__":
    unittest.main()
