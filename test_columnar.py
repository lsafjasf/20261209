"""Correctness, scan-volume and tail-latency tests for the columnar filter."""

import math
import random
import unittest

from columnar import (
    ALL_OPS,
    BlockStats,
    ColumnBlock,
    ColumnStore,
)

NAN = float("nan")


def reference_rows(blocks_values, op, value):
    """Brute-force ground truth over raw cell values (SQL null semantics)."""
    out = []
    pos = 0
    for values in blocks_values:
        for c in values:
            ok = False
            if op == "is_null":
                ok = c is None
            elif op == "is_not_null":
                ok = c is not None
            elif c is None or (isinstance(c, float) and math.isnan(c)):
                ok = False
            elif op == "eq":
                ok = c == value
            elif op == "ne":
                ok = c != value
            elif op == "lt":
                ok = c < value
            elif op == "le":
                ok = c <= value
            elif op == "gt":
                ok = c > value
            elif op == "ge":
                ok = c >= value
            elif op == "in":
                ok = any(v is not None
                         and not (isinstance(v, float) and math.isnan(v))
                         and c == v for v in value)
            if ok:
                out.append(pos)
            pos += 1
    return out


def corrupt_stats(variant):
    if variant == 0:
        return BlockStats(row_count=-3, null_count=0, min=0, max=1)
    if variant == 1:
        return BlockStats(row_count=10, null_count=99, min=0, max=1)
    if variant == 2:
        return BlockStats(row_count=10, null_count=1, min=5, max=2)  # min > max
    if variant == 3:
        return BlockStats(row_count=10, null_count=0, min=NAN, max=NAN)
    return BlockStats(row_count=10, null_count=0, min=None, max=None)


class TestNullAndNanSemantics(unittest.TestCase):
    def test_null_never_matches_comparisons(self):
        store = ColumnStore([ColumnBlock([None, 1.0, 2.0])])
        for op in ("eq", "ne", "lt", "le", "gt", "ge"):
            self.assertNotIn(0, store.filter(op, 1.0).rows, op)
        self.assertEqual(store.filter("is_null").rows, [0])
        self.assertEqual(store.filter("is_not_null").rows, [1, 2])

    def test_nan_never_matches(self):
        store = ColumnStore([ColumnBlock([NAN, 1.0])])
        self.assertEqual(store.filter("eq", NAN).rows, [])
        self.assertEqual(store.filter("ne", 1.0).rows, [])
        self.assertEqual(store.filter("gt", -1e18).rows, [1])

    def test_null_predicate_value_matches_nothing(self):
        store = ColumnStore([ColumnBlock([1.0, 2.0, None])])
        r = store.filter("eq", None)
        self.assertEqual(r.rows, [])
        self.assertEqual(r.rows_scanned, 0)  # no I/O needed at all


class TestAbnormalStats(unittest.TestCase):
    def test_abnormal_stats_not_trusted_and_self_heal(self):
        values = [float(i) for i in range(100)]
        for variant in range(5):
            block = ColumnBlock(values, corrupt_stats(variant))
            store = ColumnStore([block])
            r = store.filter("eq", 42.0)
            self.assertEqual(r.rows, [42], f"variant {variant}: false negative")
            self.assertEqual(r.blocks_rescanned, 1)
            # Healed: identical miss query now prunes via rebuilt stats.
            r2 = store.filter("eq", 1000.0)
            self.assertEqual(r2.rows, [])
            self.assertEqual(r2.rows_scanned, 0, f"variant {variant}: not healed")

    def test_lying_stats_cannot_cause_false_negatives(self):
        # Stats claim range [0,1] but data contains 42: must still be found.
        block = ColumnBlock([0.5, 42.0, None], BlockStats(3, 1, 0.0, 1.0))
        store = ColumnStore([block])
        self.assertEqual(store.filter("eq", 42.0).rows, [1])

    def test_scan_volume_stays_bounded(self):
        # 20 clean blocks + 3 corrupted; a miss query must scan only the
        # corrupted blocks (ideal 3 * 1000 rows), not the whole column.
        blocks = []
        for k in range(20):
            blocks.append(ColumnBlock([float(k * 1000 + i) for i in range(1000)]))
        bad_values = [[float(i) for i in range(1000)] for _ in range(3)]
        for bvals, variant in zip(bad_values, (1, 2, 3)):
            blocks.append(ColumnBlock(bvals, corrupt_stats(variant)))
        random.Random(1).shuffle(blocks)
        store = ColumnStore(blocks)

        r = store.filter("eq", -1.0)  # present nowhere
        self.assertEqual(r.rows, [])
        # Cost = corrupted blocks (must rescan) + <=10% audit of pruned rows.
        budget = 3 * 1000 + 0.1 * 20 * 1000
        self.assertLessEqual(r.rows_scanned, budget,
                             "scan volume exploded beyond the 10% allowance")
        # Healing + audits converge: steady-state queries scan nothing.
        last = r
        for _ in range(15):
            last = store.filter("eq", -1.0)
            self.assertEqual(last.rows, [])
            self.assertLessEqual(last.rows_scanned, 0.1 * 23 * 1000 + 1000)
        self.assertEqual(last.rows_scanned, 0)


class TestFuzzAgainstReference(unittest.TestCase):
    def test_no_false_negatives_or_positives(self):
        rng = random.Random(20261209)
        for trial in range(60):
            blocks_values = []
            blocks = []
            for _ in range(rng.randint(1, 6)):
                vals = []
                for _ in range(rng.randint(0, 200)):
                    roll = rng.random()
                    if roll < 0.2:
                        vals.append(None)
                    elif roll < 0.3:
                        vals.append(NAN)
                    else:
                        vals.append(float(rng.randint(-50, 50)))
                blocks_values.append(vals)
                if rng.random() < 0.3:
                    blocks.append(ColumnBlock(vals, corrupt_stats(rng.randint(0, 4))))
                else:
                    blocks.append(ColumnBlock(vals))
            store = ColumnStore(blocks)
            for op in ALL_OPS:
                if op in ("is_null", "is_not_null"):
                    value = None
                elif op == "in":
                    value = [float(rng.randint(-60, 60)) for _ in range(3)]
                    value += [None, NAN]
                else:
                    value = float(rng.randint(-60, 60))
                got = store.filter(op, value).rows
                want = reference_rows(blocks_values, op, value)
                self.assertEqual(got, want, f"trial {trial} op {op} value {value}")


class TestTailLatency(unittest.TestCase):
    def test_p99_under_150ms(self):
        rng = random.Random(7)
        n_blocks, block_rows = 100, 10_000  # 1M cells
        blocks = []
        for k in range(n_blocks):
            vals = [None if rng.random() < 0.05 else float(rng.randint(0, 10**6))
                    for _ in range(block_rows)]
            if k % 17 == 0:  # sprinkle abnormal stats blocks
                stats = BlockStats(len(vals), -1, NAN, 9e9)
                blocks.append(ColumnBlock(vals, stats))
            else:
                blocks.append(ColumnBlock(vals))
        store = ColumnStore(blocks)

        queries = ([("eq", float(i * 9973 % 10**6)) for i in range(40)]
                   + [("lt", 5e5), ("ge", 9.9e5), ("is_null", None),
                      ("is_not_null", None), ("in", [1.0, 2.0, 3.0])])
        # Warm-up: heals abnormal blocks and verifies stats once, as any
        # steady-state engine would have done long before p99 matters.
        for op, v in queries:
            store.filter(op, v)
        latencies = []
        for op, v in queries:
            r = store.filter(op, v)
            latencies.append(r.latency_ms)
            self.assertEqual(r.rows, reference_rows(
                [b.values for b in store.blocks], op, v))
        p99 = sorted(latencies)[int(len(latencies) * 0.99) - 1]
        self.assertLess(p99, 150.0, f"tail latency {p99:.1f}ms exceeds 150ms")


if __name__ == "__main__":
    unittest.main()
