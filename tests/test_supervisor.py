import os
import sys
import tempfile
import time
import unittest

from supervisor.supervisor import Supervisor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKER = os.path.join(ROOT, "worker.py")


def parse_life(path):
    events = []
    with open(path) as fh:
        for line in fh:
            ev, pid, ts = line.split()
            events.append((ev, int(pid), float(ts)))
    return events


class SupervisorIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = os.path.join(self.tmp.name, "state")
        self.life_log = os.path.join(self.tmp.name, "life.log")
        self.lines = []
        self.sup = None

    def tearDown(self):
        if self.sup:
            self.sup.stop()
        self.tmp.cleanup()

    def make_supervisor(self, *worker_args, **kwargs):
        kwargs.setdefault("stable_after", 2.0)
        self.sup = Supervisor(
            [sys.executable, WORKER, *worker_args],
            self.state_dir,
            env={"LIFE_LOG": self.life_log},
            log=self.lines.append,
            **kwargs,
        )
        return self.sup

    def wait_for_ready_lines(self, count, timeout=8.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            ready = [line for line in self.lines if "READY" in line]
            if len(ready) >= count:
                return ready
            time.sleep(0.02)
        self.fail("timed out waiting for READY lines")

    def test_recovery_under_5s_and_single_instance(self):
        sup = self.make_supervisor("--crash-after", "0.3")
        sup.start()
        time.sleep(3.0)
        sup.stop()

        events = parse_life(self.life_log)
        starts = [e for e in events if e[0] == "START"]
        self.assertGreaterEqual(len(starts), 3, "expected several restarts")

        for i, (ev, pid, ts) in enumerate(events):
            if ev == "CRASH":
                nxt = next((e for e in events[i + 1:] if e[0] == "START"), None)
                if nxt is None and i == len(events) - 1:
                    continue  # final crash: supervisor was stopped
                self.assertIsNotNone(nxt, "crash not followed by restart")
                self.assertLess(nxt[2] - ts, 5.0, "recovery exceeded 5s")

        alive = 0
        for ev, pid, ts in sorted(events, key=lambda e: e[2]):
            alive += 1 if ev == "START" else -1
            self.assertLessEqual(alive, 1, "two instances coexisted")
            self.assertGreaterEqual(alive, 0)

    def test_graceful_handover_no_loss(self):
        sup = self.make_supervisor()
        sup.start()
        self.wait_for_ready_lines(1)
        time.sleep(0.6)
        sup.restart()
        ready = self.wait_for_ready_lines(2)
        seqs = [int(line.split("seq=")[1]) for line in ready]
        self.assertGreater(seqs[1], 0, "new instance lost the processed count")
        self.assertFalse(
            any("STATE-ERROR" in line for line in self.lines),
            "state error during handover",
        )
        # Commit happens before the READY line is logged, so the handover
        # file must already be promoted and cleared here.
        self.assertFalse(
            os.path.exists(os.path.join(self.state_dir, "handover.json")),
            "handover not committed after ack",
        )
        sup.stop()

    def test_wedged_child_escalates_and_recovers(self):
        sup = self.make_supervisor("--ignore-term", term_grace=0.5)
        sup.start()
        self.wait_for_ready_lines(1)
        t0 = time.monotonic()
        sup.restart()
        self.wait_for_ready_lines(2)
        elapsed = time.monotonic() - t0
        sup.stop()
        self.assertLess(elapsed, 5.0, "wedged child blocked recovery beyond 5s")

    def test_stop_leaves_no_child(self):
        sup = self.make_supervisor()
        sup.start()
        self.wait_for_ready_lines(1)
        pid = sup.child_pid
        self.assertIsNotNone(pid)
        sup.stop()
        self.assertIsNone(sup.child_pid)
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_repeated_failure_grows_backoff(self):
        sup = self.make_supervisor("--crash-after", "0.05")
        sup.start()
        time.sleep(2.0)
        sup.stop()
        self.assertGreaterEqual(sup.restart_count, 3)
        self.assertGreaterEqual(sup.backoff.failures, 2)


if __name__ == "__main__":
    unittest.main()
