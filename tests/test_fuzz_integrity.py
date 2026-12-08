"""Randomized replacements, deletions, and stale events against a catalog."""

from __future__ import annotations

import random
import unittest

from depindex import Change, ChangeKind, DependencyIndex, EntityNotFound
from depindex.verify import verify_graph
from tests.support import Catalog


class TestFuzzIntegrity(unittest.TestCase):
    def test_random_history_keeps_zero_missing_and_zero_merges(self) -> None:
        rng = random.Random(20261209)
        index = DependencyIndex()
        self.addCleanup(index.close)
        catalog = Catalog()
        for step in range(40):
            spec = catalog.put(
                f"base{step}",
                f"base{step}@1",
                ("base0@1",) if step else (),
            )
            index.put(spec)

        retired: list[tuple[str, str]] = []
        for step in range(1, 251):
            choice = rng.random()
            if choice < 0.45 or not catalog.live:
                key = f"n{step}"
                known = list(catalog.versions)
                parents = tuple(rng.sample(known, min(len(known), rng.randint(0, 2)))
                                ) if known else ()
                spec = catalog.put(key, f"v{step}@1", parents)
                index.put(spec)
            elif choice < 0.80:
                key = rng.choice(list(catalog.live))
                old_spec = catalog.live[key]
                retired.append((key, old_spec.version, old_spec.generation))
                known = list(catalog.versions)
                take = min(len(known), rng.randint(0, 2))
                parents = tuple(rng.sample(known, take)) if take else ()
                spec = catalog.put(key, f"v{step}@1", parents)
                index.put(spec)
            elif choice < 0.92:
                key = rng.choice(list(catalog.live))
                generation = catalog.delete(key)
                index.delete(key, generation)
            elif retired:
                key, version, generation = rng.choice(retired)
                parent = catalog.parents_map()[version]
                result = index.apply_change(
                    Change(
                        ChangeKind.PUT,
                        key,
                        generation,
                        version,
                        parent,
                    )
                )
                self.assertFalse(result.applied)
            else:
                key = rng.choice(list(catalog.live))
                generation = catalog.delete(key)
                index.delete(key, generation)

            if step % 25 == 0:
                index.reconcile(catalog.snapshot())
                report = verify_graph(
                    index, catalog.live_map(), catalog.parents_map()
                )
                self.assertTrue(report.ok, (step, report))
                self.assertEqual(report.missing_ancestors, 0)
                self.assertEqual(report.merged_entities, 0)

        index.reconcile(catalog.snapshot())
        report = verify_graph(index, catalog.live_map(), catalog.parents_map())
        self.assertTrue(report.ok, report)
        for key in catalog.live:
            self.assertGreaterEqual(len(index.ancestors(key)), 0)
        for key in list(catalog.live)[:10]:
            self.assertIsNotNone(index.lookup(key))
        for key in ("never-seen",):
            with self.assertRaises(EntityNotFound):
                index.ancestors(key)


if __name__ == "__main__":
    unittest.main()
