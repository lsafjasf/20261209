"""Real-process crash recovery via tools/crash_worker.py (os._exit)."""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from consumer_cursor import Consumer
from consumer_cursor.scenario import generate_backlog

WORKER = os.path.join(os.path.dirname(__file__), "..", "tools", "crash_worker.py")


class SubprocessCrashTests(unittest.TestCase):
    def test_hard_kill_then_restart_converges_exactly(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log = root / "log.bin"
            state = root / "state"
            n = 3000
            generate_backlog(log, n, write_batch=1000)

            env = dict(os.environ)
            for target in (999, 2000):
                proc = subprocess.run(
                    [
                        sys.executable, WORKER,
                        "--log", str(log),
                        "--state", str(state),
                        "--batch-size", "256",
                        "--stage", "after_sink_sync",
                        "--target-offset", str(target),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=120,
                    env=env,
                )
                self.assertEqual(proc.returncode, 9, proc.stderr[-2000:])
                self.assertIn("hard exit", proc.stderr)

            # Third "restart": an in-process consumer drains the remainder.
            with Consumer(log, state, batch_size=256) as consumer:
                consumer.catch_up()
                self.assertEqual(consumer.committed_offset, n)
                self.assertEqual(consumer.sink.unique_count(), n)
                table = consumer.sink.rows()
                keys = {f"orders-p0-o{i}" for i in range(n)}
                self.assertEqual(set(table), keys)

            # A fourth fresh reopen reads the committed cursor and changes nothing.
            with Consumer(log, state, batch_size=256) as consumer:
                stats = consumer.catch_up()
                self.assertEqual(stats.records_seen, 0)
                self.assertEqual(consumer.sink.unique_count(), n)


if __name__ == "__main__":
    unittest.main(verbosity=2)
