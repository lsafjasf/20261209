"""Local query isolation when the source epoch is ahead of the view."""

from __future__ import annotations

import unittest

from depindex import DependencyIndex, EntitySpec, IndexService, StaleIndexError
from depindex.verify import verify_graph
from tests.support import Catalog


class FakeSource:
    def __init__(self, epoch: int, catalog: Catalog):
        self.epoch = epoch
        self.catalog = catalog

    def load_snapshot(self) -> tuple[int, dict[str, EntitySpec]]:
        return self.epoch, self.catalog.snapshot()


class TestIndexService(unittest.TestCase):
    def test_query_fails_until_full_snapshot_is_applied(self) -> None:
        index = DependencyIndex()
        self.addCleanup(index.close)
        catalog = Catalog()
        old_root = catalog.put("root", "root@1")
        old_lib = catalog.put("lib", "lib@1", ("root@1",))
        old_app = catalog.put("app", "app@1", ("lib@1",))
        for spec in (old_root, old_lib, old_app):
            index.put(spec)

        service = IndexService(index, applied_epoch=1, required_epoch=1)
        self.assertEqual(set(service.ancestors("app")), {"root@1", "lib@1"})

        catalog.put("new-root", "new-root@1")
        catalog.put("lib", "lib@2", ("new-root@1",))
        catalog.put("app", "app@2", ("lib@2",))
        source = FakeSource(2, catalog)
        service.source = source
        service.advance_source_epoch(2)

        with self.assertRaises(StaleIndexError):
            service.ancestors("app")
        with self.assertRaises(StaleIndexError):
            service.lookup("lib")

        result = service.sync()
        self.assertGreater(result.replaced, 0)
        self.assertEqual(service.applied_epoch, 2)
        self.assertEqual(
            set(service.ancestors("app")), {"new-root@1", "lib@2"}
        )
        report = verify_graph(index, catalog.live_map(), catalog.parents_map())
        self.assertTrue(report.ok, report)

    def test_partial_failure_stays_isolated(self) -> None:
        index = DependencyIndex()
        self.addCleanup(index.close)
        catalog = Catalog()
        catalog.put("app", "app@1")
        index.put(EntitySpec("app", "app@1", generation=1))
        service = IndexService(index, applied_epoch=1, required_epoch=1)

        broken = {
            "app": EntitySpec("app", "app@1", (), 1),
            "child": EntitySpec("child", "child@1", ("missing@1",), 1),
        }
        service.advance_source_epoch(2)
        with self.assertRaises(Exception):
            service.sync_from(2, broken)
        self.assertEqual(service.applied_epoch, 1)
        with self.assertRaises(StaleIndexError):
            service.ancestors("app")


if __name__ == "__main__":
    unittest.main()
