"""Contrast tests: the two historical failure modes really are detectable.

These tiny naive protocols reproduce the bugs described in the task
("restart skips records" and "restart causes permanent duplicates").  They
prove the verification oracle used by the fixed suite/bench has teeth.
"""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from consumer_cursor.log import RecordLog
from consumer_cursor.scenario import generate_backlog


class OptimisticCursorConsumer:
    """BUG: cursor is advanced/durable before the batch effects are applied."""

    def __init__(self, log_path, cursor_path, batch_size=256, crash_after_commit_at=None):
        self.log = RecordLog(log_path)
        self.cursor_path = Path(cursor_path)
        self.batch_size = batch_size
        self.crash_after_commit_at = crash_after_commit_at
        self.applied: list[int] = []
        self.offset = self._load_cursor()

    def _load_cursor(self):
        if self.cursor_path.exists():
            return int(json.loads(self.cursor_path.read_text())["offset"])
        return 0

    def _save_cursor(self, offset):
        self.cursor_path.write_text(json.dumps({"offset": offset}))

    def run(self):
        while True:
            batch = self.log.read_batch(self.offset, self.batch_size)
            if not batch:
                break
            end = self.offset + len(batch)
            self._save_cursor(end)  # BUG: commit first
            if self.crash_after_commit_at is not None and end >= self.crash_after_commit_at:
                raise RuntimeError("simulated crash after optimistic cursor commit")
            for record in batch:
                self.applied.append(int(record["offset"]))  # effect after commit
            self.offset = end


class NonIdempotentReplayConsumer:
    """BUG: cursor is never persisted and the output log has no dedup key."""

    def __init__(self, log_path, output_path):
        self.log = RecordLog(log_path)
        self.output_path = Path(output_path)

    def run(self):
        batch = self.log.read_batch(0, 10_000_000)
        with open(self.output_path, "a", encoding="utf-8") as handle:
            for record in batch:
                handle.write(f"{record['offset']}\n")


class NaiveFailureModeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.log = self.root / "log.bin"
        generate_backlog(self.log, 2000, write_batch=1000)

    def tearDown(self):
        self.tmp.cleanup()

    def test_optimistic_cursor_causes_skips_after_restart(self):
        cursor = self.root / "cursor.json"
        first = OptimisticCursorConsumer(self.log, cursor, batch_size=256, crash_after_commit_at=1024)
        with self.assertRaises(RuntimeError):
            first.run()
        first.log.close()
        # Restart reads the optimistically advanced cursor: records of the
        # crashed batch (and anything after) are never applied.
        second = OptimisticCursorConsumer(self.log, cursor, batch_size=256)
        second.run()
        second.log.close()
        applied = set(second.applied)
        missing = [i for i in range(2000) if i not in applied]
        self.assertTrue(missing, "naive protocol should demonstrably skip records")
        # The batch whose cursor was committed but effects lost is skipped.
        self.assertIn(1023, missing)

    def test_unpersisted_cursor_without_idempotency_causes_permanent_dups(self):
        output = self.root / "out.txt"
        for _ in range(3):  # three restarts, each replays from offset 0
            consumer = NonIdempotentReplayConsumer(self.log, output)
            consumer.run()
            consumer.log.close()
        rows = [int(line) for line in output.read_text().split()]
        self.assertEqual(len(rows), 6000)
        self.assertEqual(len(set(rows)), 2000)
        duplicates = len(rows) - len(set(rows))
        self.assertEqual(duplicates, 4000)  # every record duplicated twice permanently


if __name__ == "__main__":
    unittest.main(verbosity=2)
