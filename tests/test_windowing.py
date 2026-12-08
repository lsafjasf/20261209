"""Functional tests: final values, dedup, no-jump snapshots, lifecycle."""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from windowing import (  # noqa: E402
    MAX_RECOMPUTE_DELAY,
    RETENTION_FACTOR,
    Event,
    IngestStatus,
    WindowEngine,
    WindowStatus,
)


def make_engine(**overrides):
    params = dict(
        window_size=10,
        allowed_lateness=2,
        recompute_delay=0.05,
        start_worker=False,
    )
    params.update(overrides)
    return WindowEngine(**params)


class IngestionTests(unittest.TestCase):
    def test_basic_aggregation_and_duplicate(self):
        engine = make_engine()
        for event_id in range(5):
            status = engine.add(Event(event_id, 1.5, "k", 2.0))
            self.assertEqual(status, IngestStatus.ACCEPTED)

        status = engine.add(Event(0, 1.5, "k", 2.0))
        self.assertEqual(status, IngestStatus.DUPLICATE)

        result = engine.query_window(1.5)
        self.assertEqual(result.total_count, 5)
        self.assertEqual(result.keys["k"].total, 10.0)
        self.assertEqual(engine.stats.duplicates, 1)

    def test_duplicate_never_doubles_count(self):
        engine = make_engine()
        for event_id in range(10):
            engine.add(Event(event_id, 3.0, "a"))
        # Replay every event three times.
        for _ in range(3):
            for event_id in range(10):
                self.assertEqual(
                    engine.add(Event(event_id, 3.0, "a")),
                    IngestStatus.DUPLICATE,
                )
        result = engine.query_window(3.0)
        self.assertEqual(result.total_count, 10)


class LateEventTests(unittest.TestCase):
    def _seed_closed_window(self, engine, count=5):
        for event_id in range(count):
            engine.add(Event(event_id, 1.0, "k"))
        # Frontier 12 -> watermark 10: window [0,10) closes.
        for event_id in range(100, 103):
            engine.add(Event(event_id, 12.0, "k"))
        engine.sweep()
        result = engine.query_window(1.0)
        self.assertEqual(result.status, WindowStatus.CLOSED)
        return result

    def test_late_event_buffered_then_corrected(self):
        engine = make_engine()
        before = self._seed_closed_window(engine)
        self.assertEqual(before.total_count, 5)

        status = engine.add(Event(200, 5.0, "k"))
        self.assertEqual(status, IngestStatus.BUFFERED)
        self.assertEqual(engine.pending_corrections(), 1)

        # Displayed result must not change while the correction is deferred.
        self.assertIs(engine.query_window(1.0), before)
        self.assertEqual(engine.query_window(1.0).total_count, 5)

        engine.flush_pending()
        after = engine.query_window(1.0)
        self.assertEqual(after.total_count, 6)
        self.assertIsNot(after, before)

    def test_duplicate_of_buffered_correction_rejected(self):
        engine = make_engine()
        self._seed_closed_window(engine)
        engine.add(Event(200, 5.0, "k"))
        self.assertEqual(
            engine.add(Event(200, 5.0, "k")), IngestStatus.DUPLICATE
        )
        engine.flush_pending()
        # After the correction lands, the same replay is still a duplicate.
        self.assertEqual(
            engine.add(Event(200, 5.0, "k")), IngestStatus.DUPLICATE
        )
        self.assertEqual(engine.query_window(1.0).total_count, 6)

    def test_late_correction_does_not_jump_other_windows(self):
        engine = make_engine()
        first = self._seed_closed_window(engine, count=5)
        # Window [10,20) already exists from the seeding events.
        other_before = engine.query_window(12.0)
        self.assertEqual(other_before.total_count, 3)

        engine.add(Event(201, 5.0, "k"))  # late into [0,10)
        engine.flush_pending()

        # The untouched window keeps the exact same snapshot object.
        self.assertIs(engine.query_window(12.0), other_before)
        self.assertEqual(engine.query_window(12.0).total_count, 3)
        # Only the corrected window gets a new snapshot.
        self.assertIsNot(engine.query_window(1.0), first)
        self.assertEqual(engine.query_window(1.0).total_count, 6)

    def test_final_value_is_order_independent(self):
        events = [
            Event(event_id, float(event_id % 9), f"k{event_id % 3}")
            for event_id in range(40)
        ]

        def run(order):
            engine = make_engine()
            for event in order:
                engine.add(event)
            # Push the watermark past every window plus lateness.
            engine.add(Event(900, 40.0, "k"))
            engine.sweep()
            return {
                result.window_start: (result.total_count, dict(result.keys))
                for result in engine.query_active()
            }

        reference = run(list(events))
        shuffled = list(events)
        shuffled.reverse()
        self.assertEqual(run(shuffled), reference)

        # Interleave replays: every duplicate must leave the value intact.
        engine = make_engine()
        for event in events:
            engine.add(event)
            engine.add(Event(event.event_id, event.timestamp, event.key))
        engine.add(Event(901, 40.0, "k"))
        engine.sweep()
        replayed = {
            result.window_start: result.total_count
            for result in engine.query_active()
        }
        self.assertEqual(
            replayed,
            {start: total for start, (total, _) in reference.items()},
        )


class LifecycleTests(unittest.TestCase):
    def test_close_finalize_evict_phases(self):
        engine = make_engine()
        for event_id in range(4):
            engine.add(Event(event_id, 1.0, "k"))

        engine.add(Event(50, 12.0, "k"))  # wm 10 -> close [0,10)
        engine.sweep()
        self.assertEqual(
            engine.query_window(1.0).status, WindowStatus.CLOSED
        )

        engine.add(Event(51, 14.0, "k"))  # wm 12 -> finalize [0,10)
        engine.sweep()
        finalized = engine.query_window(1.0)
        self.assertEqual(finalized.status, WindowStatus.FINALIZED)
        self.assertEqual(finalized.total_count, 4)
        state = engine._windows[0]
        self.assertEqual(state.seen, set())  # heavy state released
        self.assertEqual(state.keys, {})
        self.assertEqual(engine.stats.finalized, 1)

        engine.add(Event(52, 22.0, "k"))  # frontier 22 -> evict [0,10)
        engine.sweep()
        self.assertNotIn(0, engine._windows)
        self.assertEqual(engine.stats.evicted, 1)
        # Final value still answerable from the bounded cache.
        self.assertEqual(engine.query_window(1.0).total_count, 4)

    def test_events_after_finalization_are_dropped(self):
        engine = make_engine()
        engine.add(Event(1, 1.0, "k"))
        engine.add(Event(2, 14.0, "k"))
        engine.sweep()
        self.assertEqual(
            engine.add(Event(3, 1.0, "k")), IngestStatus.DROPPED_LATE
        )

    def test_retention_horizon_is_120_percent(self):
        engine = make_engine()
        for event_id in range(3):
            engine.add(Event(event_id, 1.0, "k"))
        # Frontier 23: horizon = 23 - 12 = 11, so [0,10) is out of range.
        engine.add(Event(90, 23.0, "k"))
        self.assertEqual(
            engine.add(Event(91, 5.0, "k")), IngestStatus.DROPPED_LATE
        )
        self.assertEqual(engine.retention, 10 * RETENTION_FACTOR)

    def test_heavy_state_lifetime_bounded_by_120_percent(self):
        window_size = 10.0
        engine = make_engine(window_size=window_size, allowed_lateness=2)
        engine.add(Event(1, 0.5, "k"))
        # Any window whose end is older than 1.2x window size is gone.
        engine.add(Event(2, window_size * RETENTION_FACTOR + 1.0, "k"))
        engine.sweep()
        for state in engine._windows.values():
            if state.end <= engine._frontier - engine.retention:
                self.fail("window past retention horizon still held")

    def test_lateness_beyond_120_percent_rejected(self):
        with self.assertRaises(ValueError):
            WindowEngine(
                window_size=10,
                allowed_lateness=3,  # 10 + 3 > 12
                start_worker=False,
            )

    def test_finalize_flushes_buffered_corrections(self):
        engine = make_engine()
        for event_id in range(4):
            engine.add(Event(event_id, 1.0, "k"))
        engine.add(Event(50, 12.0, "k"))
        engine.sweep()
        engine.add(Event(60, 5.0, "k"))  # buffered, never explicitly flushed
        engine.add(Event(51, 14.0, "k"))
        engine.sweep()  # finalization must force the correction through
        self.assertEqual(engine.pending_corrections(), 0)
        self.assertEqual(engine.query_window(1.0).total_count, 5)
        # The reserved id must be released, not leaked in the pending set.
        self.assertEqual(engine._pending_ids, set())


class RecomputeTimingTests(unittest.TestCase):
    def test_recompute_delay_config_bounds(self):
        with self.assertRaises(ValueError):
            make_engine(recompute_delay=0)
        with self.assertRaises(ValueError):
            make_engine(recompute_delay=MAX_RECOMPUTE_DELAY + 0.1)
        make_engine(recompute_delay=MAX_RECOMPUTE_DELAY)

    def test_worker_applies_correction_within_delay(self):
        engine = WindowEngine(
            window_size=10,
            allowed_lateness=2,
            recompute_delay=0.1,
            start_worker=True,
        )
        try:
            for event_id in range(4):
                engine.add(Event(event_id, 1.0, "k"))
            engine.add(Event(50, 12.0, "k"))
            deadline = time.monotonic() + 2.0
            while engine.query_window(1.0).status != WindowStatus.CLOSED:
                time.sleep(0.01)
                self.assertLess(time.monotonic(), deadline)
            engine.add(Event(60, 5.0, "k"))
            deadline = time.monotonic() + 2.0
            while engine.query_window(1.0).total_count != 5:
                time.sleep(0.01)
                self.assertLess(time.monotonic(), deadline)
        finally:
            engine.close()


if __name__ == "__main__":
    unittest.main()
