"""Full-snapshot repair and event replay semantics."""

from __future__ import annotations

import unittest

from depindex import (
    Change,
    ChangeKind,
    DependencyIndex,
    EntitySpec,
    StaleIndexError,
)
from depindex.verify import verify_graph
from tests.support import Catalog


class TestReconcile(unittest.TestCase):
    def setUp(self) -> None:
        self.index = DependencyIndex()
        self.addCleanup(self.index.close)
        self.catalog = Catalog()

    def build_old_graph(self) -> None:
        for key, version, parents in [
            ("root", "root@1", ()),
            ("lib-a", "a@1", ("root@1",)),
            ("lib-b", "b@1", ("root@1",)),
            ("app", "app@1", ("a@1", "b@1")),
            ("tool", "tool@1", ("root@1",)),
        ]:
            spec = self.catalog.put(key, version, parents)
            self.index.put(spec)

    def assert_exact(self) -> None:
        report = verify_graph(
            self.index,
            self.catalog.live_map(),
            self.catalog.parents_map(),
        )
        self.assertTrue(report.ok, report)
        self.assertEqual(report.missing_ancestors, 0)
        self.assertEqual(report.merged_entities, 0)

    def test_lost_events_are_repaired_by_snapshot(self) -> None:
        self.build_old_graph()
        self.assert_exact()

        # The source replaces two entities and deletes another, while every
        # incremental event is lost.  The local index still has old data.
        self.catalog.put("new-root", "new-root@1")
        self.catalog.put("lib-a", "a@2", ("new-root@1",))
        self.catalog.put("lib-b", "b@2", ())
        self.catalog.put("app", "app@2", ("a@2", "b@2"))
        self.catalog.delete("tool")

        self.assertNotEqual(self.index.lookup("lib-a").version, "a@2")
        result = self.index.reconcile(self.catalog.snapshot())
        self.assertEqual(result.added, 1)
        self.assertEqual(result.replaced, 3)
        self.assertEqual(result.deleted, 1)
        self.assert_exact()
        self.assertEqual(
            set(self.index.ancestors("app")),
            {"a@2", "b@2", "new-root@1"},
        )
        self.assertIsNone(self.index.lookup("tool"))

    def test_delayed_event_cannot_resurrect_old_identity(self) -> None:
        self.build_old_graph()
        self.catalog.put("new-root", "new-root@1")
        replacement = self.catalog.put("lib-a", "a@2", ("new-root@1",))
        self.index.reconcile(self.catalog.snapshot())

        delayed = Change(
            ChangeKind.PUT,
            key="lib-a",
            generation=1,
            version="a@1",
            parents=("root@1",),
        )
        result = self.index.apply_change(delayed)
        self.assertFalse(result.applied)
        self.assertEqual(result.reason, "stale")
        self.assertEqual(self.index.lookup("lib-a").version, "a@2")
        self.assert_exact()

        epoch = self.index.epoch
        with self.assertRaises(StaleIndexError):
            self.index.ancestors("lib-a", min_epoch=epoch + 1)

    def test_out_of_order_delete_is_idempotent(self) -> None:
        spec = self.catalog.put("gone", "gone@1")
        self.index.put(spec)
        self.catalog.delete("gone")
        first = self.index.apply_change(
            Change(ChangeKind.DELETE, "gone", generation=2)
        )
        second = self.index.apply_change(
            Change(ChangeKind.DELETE, "gone", generation=2)
        )
        self.assertTrue(first.applied)
        self.assertFalse(second.applied)
        self.assertEqual(second.reason, "absent")
        self.assertEqual(self.index.epoch, first.epoch)

    def test_delete_of_absent_key_still_advances_generation(self) -> None:
        early = self.index.delete("future", generation=7)
        self.assertFalse(early.applied)
        self.assertEqual(early.generation, 7)
        result = self.index.put(EntitySpec("future", "future@1", generation=6))
        self.assertFalse(result.applied)
        self.assertEqual(result.reason, "stale")
        applied = self.index.put(EntitySpec("future", "future@2", generation=8))
        self.assertTrue(applied.applied)
        self.assertEqual(self.index.lookup("future").version, "future@2")


if __name__ == "__main__":
    unittest.main()
