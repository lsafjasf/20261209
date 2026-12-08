"""Crash-injection tests for the four cross-store invariants."""

import tempfile
import time
import unittest
from pathlib import Path

from txstore import Coordinator
from txstore.stores import InjectedFailure


class AtomicityTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def _crash_between_stores(self, tx_id="tx-1"):
        """Commit that dies after store A succeeded, before store B."""
        coord = Coordinator(self.dir)
        coord.store_b.fail_on_op(f"{tx_id}/b/0")
        with self.assertRaises(InjectedFailure):
            coord.commit(tx_id, [("k1", "v1")], [("k2", "v2")])
        return coord

    def test_partial_success_not_visible(self):
        coord = self._crash_between_stores()
        # Store A really did apply its half (partial success happened)...
        self.assertEqual(coord.store_a.raw("k1"), "v1")
        self.assertIsNone(coord.store_b.raw("k2"))
        # ...but neither half is externally visible.
        self.assertIsNone(coord.read("a", "k1"))
        self.assertIsNone(coord.read("b", "k2"))

    def test_recovery_completes_with_zero_duplicate_side_effects(self):
        crashed = self._crash_between_stores()
        self.assertEqual(crashed.store_a.apply_count, 1)
        # Restart: fresh coordinator over the same durable state.
        coord = Coordinator(self.dir)
        coord.recover()
        # Final state: both halves present and visible.
        self.assertEqual(coord.read("a", "k1"), "v1")
        self.assertEqual(coord.read("b", "k2"), "v2")
        # Store A's replay was deduped: still exactly one real mutation.
        self.assertEqual(coord.store_a.apply_count, 1)
        self.assertEqual(coord.store_b.apply_count, 1)
        # Recovery is idempotent too.
        coord.recover()
        self.assertEqual(coord.store_a.apply_count, 1)
        self.assertEqual(coord.store_b.apply_count, 1)

    def test_commit_tail_latency_under_200ms(self):
        coord = Coordinator(self.dir)
        for i in range(50):
            start = time.perf_counter()
            coord.commit(f"tx-lat-{i}", [(f"a{i}", "x")], [(f"b{i}", "y")])
            elapsed_ms = (time.perf_counter() - start) * 1000
            self.assertLess(elapsed_ms, 200, f"commit {i} took {elapsed_ms:.1f} ms")

    def test_journal_state_stays_bounded(self):
        coord = Coordinator(self.dir)
        for i in range(200):
            coord.commit(f"tx-b-{i}", [(f"a{i}", "x")], [(f"b{i}", "y")])
        self.assertEqual(len(coord.journal), 0)
        journal_bytes = (self.dir / "journal.log").stat().st_size
        self.assertEqual(journal_bytes, 0)
        # A crash leaves at most the in-flight txs to recover, not history.
        self._crash_between_stores("tx-stuck")
        coord2 = Coordinator(self.dir)
        self.assertEqual(len(coord2.journal.pending()), 1)
        coord2.recover()
        self.assertEqual(len(coord2.journal), 0)


if __name__ == "__main__":
    unittest.main()
