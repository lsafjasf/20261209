import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _spawn(data_dir: str, drain: bool = False) -> subprocess.Popen:
    cmd = [
        sys.executable,
        "-m",
        "fencework.daemon",
        "--data-dir",
        data_dir,
        "run",
        "--concurrency",
        "2",
        "--lease-ms",
        "250",
        "--heartbeat-ms",
        "80",
        "--retry-backoff-ms",
        "20",
    ]
    if drain:
        cmd += ["--drain", "--idle-timeout-s", "2"]
    return subprocess.Popen(
        cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )


def _wait_ready(proc: subprocess.Popen) -> None:
    assert proc.stdout is not None
    for _ in range(200):
        line = proc.stdout.readline()
        if '"ready"' in line:
            return
        if not line and proc.poll() is not None:
            raise AssertionError(proc.stdout.read())
        time.sleep(0.02)
    raise AssertionError("worker not ready")


class ProcessRecoveryTests(unittest.TestCase):
    def test_sigkill_chain_then_drain(self) -> None:
        with tempfile.TemporaryDirectory() as data_dir:
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "fencework.daemon",
                    "--data-dir",
                    data_dir,
                    "enqueue",
                    "job",
                    "payload",
                    "--count",
                    "12",
                ],
                cwd=ROOT,
                check=True,
                capture_output=True,
                text=True,
            )
            for _ in range(6):
                proc = _spawn(data_dir)
                _wait_ready(proc)
                time.sleep(0.08)
                proc.send_signal(signal.SIGKILL)
                proc.wait(timeout=10)
                if proc.stdout is not None:
                    proc.stdout.close()

            drain = _spawn(data_dir, drain=True)
            out, _ = drain.communicate(timeout=30)
            self.assertEqual(drain.returncode, 0, out)

            stats_proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "fencework.daemon",
                    "--data-dir",
                    data_dir,
                    "stats",
                ],
                cwd=ROOT,
                check=True,
                capture_output=True,
                text=True,
            )
            stats = json.loads(stats_proc.stdout)
            self.assertEqual(stats["total"], 12)
            self.assertEqual(stats["tasks"].get("succeeded"), 12)
            self.assertEqual(stats["effects"], 12)
            files = sorted(os.listdir(os.path.join(data_dir, "effects")))
            self.assertEqual(len(files), 12)


if __name__ == "__main__":
    unittest.main()
