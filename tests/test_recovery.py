"""Recovery correctness: crash matrix, repeated restarts, bounded state."""

import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from consumer_cursor import Consumer
from consumer_cursor.scenario import Fault, catch_up_with_restarts, generate_backlog


class RecoveryScenarioTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.log = self.root / "log.bin"
        self.state = self.root / "state"

    def tearDown(self):
        self.tmp.cleanup()

    def _run(self, n=3000, batch=128, faults=None, compact=4096):
        generate_backlog(self.log, n, write_batch=1000)
        return catch_up_with_restarts(
            self.log, self.state, n, batch_size=batch,
            faults=faults or [], sink_compact_after_frames=compact,
        )

    def test_clean_run_covers_every_record_once_logically(self):
        report = self._run(n=2000, batch=256)
        self.assertEqual(report.attempts, 1)
        self.assertEqual(report.crashes, 0)
        self.assertEqual(report.final_cursor_offset, 2000)
        self.assertEqual(report.unique_rows, 2000)
        self.assertEqual(report.missing_offsets, [])
        self.assertEqual(report.extra_keys, [])
        self.assertEqual(report.total_transient_duplicates, 0)
        self.assertTrue(report.invariant_ok(), report.checks)

    def test_crash_at_every_protocol_stage_converges(self):
        stages = [
            ("batch_start", 500),
            ("before_apply", 500),
            ("after_apply", 500),
            ("after_sink_sync", 500),
            ("after_cursor_commit", 500),
        ]
        for stage, target in stages:
            with self.subTest(stage=stage):
                tmp = tempfile.TemporaryDirectory()
                try:
                    log = Path(tmp.name) / "log.bin"
                    state = Path(tmp.name) / "state"
                    generate_backlog(log, 3000, write_batch=1000)
                    report = catch_up_with_restarts(
                        log, state, 3000, batch_size=128,
                        faults=[Fault(stage, target)],
                    )
                    self.assertEqual(report.final_cursor_offset, 3000)
                    self.assertEqual(report.unique_rows, 3000)
                    self.assertEqual(report.missing_offsets, [])
                    self.assertEqual(report.extra_keys, [])
                    self.assertTrue(report.invariant_ok(), report.checks)
                    # Only the sink-sync/cursor-commit gap yields durable
                    # re-application duplicates; all are collapsed by the sink.
                    if stage == "after_sink_sync":
                        self.assertEqual(report.total_transient_duplicates, 128)
                    else:
                        self.assertEqual(report.total_transient_duplicates, 0)
                finally:
                    tmp.cleanup()

    def test_many_crashes_every_batch_still_exact(self):
        n, batch = 4096, 64
        faults = [Fault("after_sink_sync", offset) for offset in range(batch - 1, n, batch * 2)]
        report = self._run(n=n, batch=batch, faults=faults)
        self.assertGreater(report.crashes, 10)
        self.assertEqual(report.final_cursor_offset, n)
        self.assertEqual(report.unique_rows, n)
        self.assertEqual(report.missing_offsets, [])
        self.assertEqual(report.extra_keys, [])
        self.assertEqual(
            report.total_transient_duplicates,
            report.sink_gap_crashes * batch,
        )
        self.assertTrue(report.invariant_ok(), report.checks)

    def test_restart_after_partial_progress_continues_without_skip(self):
        generate_backlog(self.log, 5000, write_batch=2000)
        with Consumer(self.log, self.state, batch_size=500) as consumer:
            consumer.catch_up(max_records=1300)
            self.assertEqual(consumer.committed_offset, 1300)
        # Simulate a restart: fresh consumer resumes from the durable cursor.
        with Consumer(self.log, self.state, batch_size=500) as consumer:
            stats = consumer.catch_up()
            self.assertEqual(consumer.committed_offset, 5000)
            self.assertEqual(consumer.sink.unique_count(), 5000)
            self.assertEqual(stats.records_seen, 3700)

    def test_corrupt_cursor_replays_all_and_stays_exact(self):
        generate_backlog(self.log, 1000, write_batch=500)
        with Consumer(self.log, self.state, batch_size=100) as consumer:
            consumer.catch_up()
        # Damage the cursor file, then restart: safe direction is offset 0.
        (self.state / "cursor.json").write_text("<<<corrupt>>>", encoding="utf-8")
        with Consumer(self.log, self.state, batch_size=100) as consumer:
            stats = consumer.catch_up()
            self.assertEqual(stats.cursor_fallbacks, 1)
            self.assertEqual(consumer.committed_offset, 1000)
            self.assertEqual(consumer.sink.unique_count(), 1000)
            # Full replay hits the idempotent sink: every key is a duplicate.
            self.assertEqual(consumer.sink.stats.duplicate_upserts, 1000)

    def test_bounded_recovery_state_growth(self):
        n = 60000
        report = self._run(n=n, batch=1000, compact=512,
                           faults=[Fault("after_sink_sync", 20000), Fault("after_sink_sync", 50000)])
        self.assertEqual(report.unique_rows, n)
        self.assertGreaterEqual(report.compactions, 1)
        # Cursor is a single small JSON integer regardless of backlog size.
        self.assertLess(report.cursor_bytes, 4096)
        cursor_text = (self.state / "cursor.json").read_text()
        self.assertNotIn("seen", cursor_text)
        self.assertNotIn("event_id", cursor_text)
        # WAL stays bounded between/after compactions; the snapshot holds the
        # one-row-per-key result set, not duplicate history.
        self.assertLess(report.wal_bytes, 2 * 1024 * 1024)
        self.assertTrue(report.invariant_ok(), report.checks)

    def test_throughput_small_regression_guard(self):
        n = 50000
        generate_backlog(self.log, n, write_batch=10000)
        started = time.perf_counter()
        with Consumer(self.log, self.state, batch_size=2000) as consumer:
            consumer.catch_up()
            self.assertEqual(consumer.sink.unique_count(), n)
        elapsed = time.perf_counter() - started
        self.assertLess(elapsed, 30.0, f"50k catch-up took {elapsed:.1f}s")


if __name__ == "__main__":
    unittest.main(verbosity=2)
