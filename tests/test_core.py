"""Identity, replacement, deletion, and fail-closed query contracts."""

from __future__ import annotations

import unittest

from depindex import (
    DependencyIndex,
    EntityNotFound,
    EntitySpec,
    IdentityConflict,
    PutResult,
    UnknownDependency,
)
from depindex.verify import verify_graph, verify_internal

class TestReplacementIdentity(unittest.TestCase):
    def setUp(self) -> None:
        self.index = DependencyIndex()
        self.addCleanup(self.index.close)

    def put(self, key: str, version: str, parents=(), generation=1) -> PutResult:
        return self.index.put(
            EntitySpec(key, version, tuple(parents), generation=generation)
        )

    def test_replace_never_merges_two_incarnations(self) -> None:
        self.put("root", "root@1")
        self.put("lib", "lib@1", ("root@1",))
        self.put("app", "app@1", ("lib@1",))
        self.assertEqual(
            set(self.index.ancestors("app")), {"root@1", "lib@1"}
        )

        self.put("other-root", "other@1")
        self.put("lib", "lib@2", ("other@1",), generation=2)

        self.assertEqual(
            set(self.index.ancestors("lib")), {"other@1"}
        )
        self.assertEqual(
            set(self.index.ancestors("app")), {"root@1", "lib@1"}
        )
        self.assertEqual(self.index.lookup("lib").version, "lib@2")
        self.assertEqual(self.index.lookup_version("lib@1").version, "lib@1")
        self.assertFalse(self.index.lookup_version("lib@1").live)

        live = {
            "root": "root@1",
            "other-root": "other@1",
            "lib": "lib@2",
            "app": "app@1",
        }
        parents = {
            "root@1": (),
            "other@1": (),
            "lib@1": ("root@1",),
            "lib@2": ("other@1",),
            "app@1": ("lib@1",),
        }
        report = verify_graph(self.index, live, parents)
        self.assertTrue(report.ok, report)
        self.assertEqual(report.missing_ancestors, 0)
        self.assertEqual(report.merged_entities, 0)
        structural = verify_internal(self.index)
        self.assertTrue(structural.ok, structural)

    def test_delete_keeps_exact_historical_ancestry(self) -> None:
        self.put("root", "root@1")
        self.put("mid", "mid@1", ("root@1",))
        self.put("leaf", "leaf@1", ("mid@1",))

        result = self.index.delete("mid", generation=2)
        self.assertTrue(result.applied)
        self.assertIsNone(self.index.lookup("mid"))
        with self.assertRaises(EntityNotFound):
            self.index.ancestors("mid")
        self.assertEqual(
            set(self.index.ancestors("leaf")), {"root@1", "mid@1"}
        )

        self.put("mid", "mid@2", (), generation=3)
        self.assertEqual(
            set(self.index.ancestors("leaf")), {"root@1", "mid@1"}
        )
        self.assertEqual(set(self.index.ancestors("mid")), set())

    def test_identity_token_cannot_be_reused(self) -> None:
        self.put("root", "root@1")
        self.put("a", "same@1")
        with self.assertRaises(IdentityConflict):
            self.put("b", "same@1")
        with self.assertRaises(IdentityConflict):
            self.put("a", "same@1", ("root@1",))
        with self.assertRaises(UnknownDependency):
            self.put("child", "child@1", ("missing@1",))

        self.index.delete("a", generation=2)
        result = self.put("a", "same@1", generation=3)
        self.assertFalse(result.applied)
        self.assertEqual(result.reason, "stale")
        self.assertIsNone(self.index.lookup("a"))

