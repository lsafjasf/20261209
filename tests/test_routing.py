import unittest
from collections import Counter

from shardkv.routing import (
    DEFAULT_SLOT_COUNT,
    MetadataCoordinator,
    RoutingTable,
    fnv1a64,
    hrw_plan,
    range_plan,
    slot_for_key,
    stable_hash64,
)


class HashTests(unittest.TestCase):
    def test_fnv_known_vectors(self):
        self.assertEqual(fnv1a64(""), 0xCBF29CE484222325)
        self.assertEqual(fnv1a64("a"), 0xAF63DC4C8601EC8C)

    def test_stable_hash_deterministic(self):
        self.assertEqual(stable_hash64("hrw", "n0", "3"),
                         stable_hash64("hrw", "n0", "3"))
        self.assertNotEqual(stable_hash64("hrw", "n0", "3"),
                            stable_hash64("hrw", "n1", "3"))

    def test_slot_distribution_is_uniform(self):
        buckets = Counter(slot_for_key(f"key-{i}", 1024) for i in range(4096))
        self.assertGreater(len(buckets), 950)
        # 4096 balls into 1024 buckets (Poisson mean 4); a max around 13 is normal.
        self.assertLessEqual(max(buckets.values()), 16)


class PlannerTests(unittest.TestCase):
    def test_hrw_balanced_and_order_independent(self):
        plan3 = hrw_plan(["n0", "n1", "n2"], 1024)
        dist = Counter(plan3)
        for node, count in dist.items():
            self.assertGreater(count, 250, f"{node} underloaded: {count}")
            self.assertLess(count, 420, f"{node} overloaded: {count}")
        self.assertEqual(plan3, hrw_plan(["n2", "n0", "n1"], 1024))

    def test_hrw_add_remove_moves_roughly_one_share(self):
        plan4 = hrw_plan(["n0", "n1", "n2", "n3"], 1024)
        plan5 = hrw_plan(["n0", "n1", "n2", "n3", "n4"], 1024)
        moved = sum(a != b for a, b in zip(plan4, plan5))
        self.assertGreater(moved, 150)
        self.assertLess(moved, 400)
        # Removing the added node reproduces the original table exactly.
        plan4_again = hrw_plan(["n0", "n1", "n2", "n3"], 1024)
        self.assertEqual(plan4_again, plan4)

    def test_hrw_new_node_gets_slots(self):
        plan = hrw_plan(["n0", "n1", "n2", "n3", "n4"], 1024)
        self.assertIn("n4", set(plan))
        self.assertGreater(Counter(plan)["n4"], 100)

    def test_range_plan_contiguous(self):
        plan = range_plan(["a", "b", "c"], 12)
        self.assertEqual(plan[:4], ("a",) * 4)
        self.assertEqual(plan[4:8], ("b",) * 4)
        self.assertEqual(plan[8:], ("c",) * 4)

    def test_empty_nodes_rejected(self):
        with self.assertRaises(ValueError):
            hrw_plan([], 16)
        with self.assertRaises(ValueError):
            range_plan([], 16)


class RoutingTableTests(unittest.TestCase):
    def test_immutable_snapshot(self):
        table = RoutingTable(epoch=0, owners=("a", "b"), slot_count=2)
        self.assertEqual(table.owner_for_key("anything") in ("a", "b"), True)
        with self.assertRaises(Exception):
            table.epoch = 1  # type: ignore[misc]

    def test_moved_slots_diff(self):
        old = RoutingTable(0, ("a", "a", "b", "b"), slot_count=4)
        new = RoutingTable(1, ("a", "c", "b", "c"), slot_count=4)
        moved = new.moved_slots_from(old)
        self.assertEqual(moved, {1: ("a", "c"), 3: ("b", "c")})

    def test_coordinator_publish_slot_keeps_history(self):
        coord = MetadataCoordinator(
            RoutingTable(0, ("a", "a", "b"), slot_count=3)
        )
        first = coord.publish_slot(1, "c")
        self.assertEqual(first.epoch, 1)
        self.assertEqual(first.owners, ("a", "c", "b"))
        second = coord.publish_slot(2, "c")
        self.assertEqual(second.epoch, 2)
        self.assertEqual(second.owners, ("a", "c", "c"))
        # Old snapshots remain valid and unchanged.
        self.assertEqual(coord.table_at(0).owners, ("a", "a", "b"))
        self.assertEqual(coord.current().epoch, 2)

    def test_default_slot_count_constant(self):
        self.assertEqual(DEFAULT_SLOT_COUNT, 1024)


if __name__ == "__main__":
    unittest.main()
