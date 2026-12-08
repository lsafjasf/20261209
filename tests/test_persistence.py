"""Reopening the index preserves identities, edges, and epochs."""

from __future__ import annotations

import os
import shutil
import tempfile
import unittest

from depindex import DependencyIndex, EntitySpec, IdentityConflict
from depindex.verify import verify_graph
from tests.support import Catalog


class TestPersistence(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="depindex-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.db = os.path.join(self.tmp, "index.db")
        self.catalog = Catalog()

    def test_reopen_keeps_replacement_history(self) -> None:
        index = DependencyIndex(self.db)
        first = self.catalog.put("root", "root@1")
        a1 = self.catalog.put("lib", "lib@1", ("root@1",))
        app1 = self.catalog.put("app", "app@1", ("lib@1",))
        for spec in (first, a1, app1):
            index.put(spec)
        epoch = index.epoch
        self.catalog.put("new-root", "new-root@1")
        a2 = self.catalog.put("lib", "lib@2", ("new-root@1",))
        index.reconcile(self.catalog.snapshot())
        index.close()

        reopened = DependencyIndex(self.db)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.epoch, epoch + 2)
        self.assertEqual(reopened.lookup("lib").version, "lib@2")
        self.assertEqual(reopened.lookup_version("lib@1").version, "lib@1")
        self.assertEqual(
            set(reopened.ancestors("app")), {"lib@1", "root@1"}
        )
        report = verify_graph(
            reopened, self.catalog.live_map(), self.catalog.parents_map()
        )
        self.assertTrue(report.ok, report)

    def test_tombstone_identity_survives_reopen(self) -> None:
        index = DependencyIndex(self.db)
        index.put(EntitySpec("a", "same@1", generation=1))
        index.delete("a", generation=2)
        index.close()
        reopened = DependencyIndex(self.db)
        self.addCleanup(reopened.close)
        with self.assertRaises(IdentityConflict):
            reopened.put(EntitySpec("b", "same@1", generation=1))


if __name__ == "__main__":
    unittest.main()
