"""Correctness tests for out-of-order merge and crash recovery."""

import os
import random
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from orderlog import Event, IngestResult, MergeEngine, MergeState
from orderlog.log import DurableLog, encode_event


def make_events(prefix, key, versions):
    return [Event(f"{prefix}-{v}", key, v, f"v{v}") for v in versions]


class MergeStateTests(unittest.TestCase):
    def test_late_older_event_never_rolls_back(self):
        state = MergeState()
        for event in make_events("e", "k", [3, 1, 2]):
            state.ingest(event)
        self.assertEqual(state.current_value("k"), "v3")
        self.assertEqual(state.current_version("k"), 3)

    def test_out_of_order_converges_same_as_in_order(self):
        versions = list(range(1, 50))
        ordered = MergeState()
        ordered.replay(make_events("e", "k", versions))

        shuffled = versions[:]
        random.Random(7).shuffle(shuffled)
        shuffled_state = MergeState()
        shuffled_state.replay(make_events("e", "k", shuffled))

        self.assertEqual(
            ordered.export()["tables"], shuffled_state.export()["tables"]
        )

    def test_duplicate_event_applied_once_even_when_older(self):
        state = MergeState()
        first = Event("x", "k", 10, "new")
        self.assertEqual(state.ingest(first), IngestResult.APPLIED)
        self.assertEqual(state.ingest(first), IngestResult.DUPLICATE)
        # A re-delivered older event is a duplicate, not a suppression/rollback.
        again = Event("x", "k", 10, "new")
        self.assertEqual(state.ingest(again), IngestResult.DUPLICATE)
        self.assertEqual(state.current_value("k"), "new")

    def test_version_tie_breaks_deterministically(self):
        left = MergeState()
        left.ingest(Event("a", "k", 5, "lo"))
        left.ingest(Event("b", "k", 5, "hi"))
        right = MergeState()
        right.ingest(Event("b", "k", 5, "hi"))
        right.ingest(Event("a", "k", 5, "lo"))
        self.assertEqual(left.current_value("k"), right.current_value("k"))
        self.assertEqual(left.current_value("k"), "hi")

    def test_multi_key_independence(self):
        state = MergeState()
        state.replay(
            [
                Event("a1", "a", 1, 1),
                Event("b2", "b", 2, 20),
                Event("a9", "a", 9, 9),
                Event("b1", "b", 1, 10),
            ]
        )
        self.assertEqual(state.current_value("a"), 9)
        self.assertEqual(state.current_value("b"), 20)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def tearDown(self):
        import shutil

        shutil.rmtree(self.dir, ignore_errors=True)

    def _engine(self, **kw):
        params = dict(batch_size=8, checkpoint_every=16)
        params.update(kw)
        engine = MergeEngine(self.dir, **params)
        self.addCleanup(engine.close)
        return engine

    def test_recovery_replays_uncheckpointed_tail(self):
        engine = self._engine()
        engine.catch_up(make_events("e", "k", range(1, 11)))
        engine.close()

        reopened = self._engine()
        self.assertEqual(reopened.current_value("k"), "v10")
        for event in make_events("e", "k", range(1, 11)):
            self.assertEqual(reopened.ingest(event), IngestResult.DUPLICATE)
        reopened.close()

    def test_recovery_after_checkpoint_keeps_value_and_dedup(self):
        engine = self._engine(checkpoint_every=4)
        engine.catch_up(make_events("e", "k", range(1, 21)))
        self.assertGreaterEqual(engine.storage_bytes(), 0)
        engine.close()

        reopened = self._engine(checkpoint_every=4)
        self.assertEqual(reopened.current_value("k"), "v20")
        # Every historical id must remain dedupable after log truncation.
        for event in make_events("e", "k", range(1, 21)):
            self.assertTrue(reopened.is_seen(event.event_id))
        reopened.close()

    def test_crash_between_log_write_and_merge(self):
        # Simulate a crash by appending durable frames without merging, then
        # reopening: recovery must converge as if they were ingested normally.
        with DurableLog(os.path.join(self.dir, "events.log")) as log:
            log.append_many(make_events("e", "k", [4, 2, 8, 1]))

        reopened = self._engine()
        self.assertEqual(reopened.current_value("k"), "v8")
        self.assertEqual(reopened.current_version("k"), 8)

    def test_torn_tail_frame_is_discarded_but_prefix_survives(self):
        with DurableLog(os.path.join(self.dir, "events.log")) as log:
            good = make_events("e", "k", [1, 2, 3])
            log.append_many(good)
        path = os.path.join(self.dir, "events.log")
        with open(path, "ab") as fh:
            fh.write(encode_event(Event("late", "k", 9, "v9"))[:7])
            fh.flush()
            os.fsync(fh.fileno())

        reopened = self._engine()
        self.assertEqual(reopened.current_value("k"), "v3")
        # The torn event was never registered; re-delivery now applies cleanly.
        self.assertEqual(
            reopened.ingest(Event("late", "k", 9, "v9")),
            IngestResult.APPLIED,
        )

    def test_repeated_reopen_converges_identically(self):
        engine = self._engine(checkpoint_every=5)
        engine.catch_up(make_events("e", "k", range(1, 18)))
        engine.close()
        snapshot = None
        for _ in range(4):
            reopened = self._engine(checkpoint_every=5)
            view = reopened._state.export()
            if snapshot is None:
                snapshot = view
            else:
                self.assertEqual(view, snapshot)
            reopened.close()

    def test_backlog_with_duplicates_applied_exactly_once(self):
        engine = self._engine()
        events = make_events("e", "k", range(1, 25))
        events += make_events("e", "k", range(1, 25))  # full redelivery
        random.Random(3).shuffle(events)
        stats = engine.catch_up(events)
        self.assertEqual(stats.received, 48)
        self.assertEqual(stats.duplicates, 24)
        self.assertEqual(engine.current_value("k"), "v24")
        engine.close()

        reopened = self._engine()
        self.assertEqual(reopened.current_value("k"), "v24")

    def test_crash_after_checkpoint_before_log_clear(self):
        # Manually reproduce the window: checkpoint published, but the log
        # still holds pre-checkpoint frames. Recovery must replay them and the
        # rebuilt seen set must reject every one without changing values.
        engine = self._engine(checkpoint_every=4)
        events = make_events("e", "k", range(1, 9))
        engine.catch_up(events)
        engine._write_checkpoint()
        # Re-append the same frames as if clear() never ran after the rename.
        engine._log.append_many(events)
        engine.close()

        reopened = self._engine(checkpoint_every=4)
        self.assertEqual(reopened.current_value("k"), "v8")
        for event in events:
            self.assertEqual(reopened.ingest(event), IngestResult.DUPLICATE)

    def test_recovery_is_order_independent(self):
        # Same set of events written in two different orders must converge.
        from orderlog.log import DurableLog

        versions = list(range(1, 31))
        dir_a = os.path.join(self.dir, "a")
        dir_b = os.path.join(self.dir, "b")
        engine_a = MergeEngine(dir_a, checkpoint_every=7)
        engine_a.catch_up(make_events("e", "k", versions))
        engine_a.close()

        shuffled = versions[:]
        random.Random(11).shuffle(shuffled)
        with DurableLog(os.path.join(dir_b, "events.log")) as log:
            log.append_many(make_events("e", "k", shuffled))
        engine_b = MergeEngine(dir_b, checkpoint_every=7)
        self.assertEqual(
            engine_a._state.export()["tables"],
            engine_b._state.export()["tables"],
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
