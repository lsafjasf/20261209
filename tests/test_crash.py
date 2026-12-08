from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path


class CrashRecoveryTests(unittest.TestCase):
    def test_sigkill_never_loses_acknowledged_objects(self) -> None:
        root = Path(__file__).resolve().parents[1]
        completed = subprocess.run(
            [
                sys.executable,
                str(root / "tools" / "crash_test.py"),
                "--rounds",
                "2",
                "--acks",
                "20",
            ],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(
            completed.returncode,
            0,
            msg=completed.stdout + "\n" + completed.stderr,
        )
        self.assertIn('"passed": true', completed.stdout)


if __name__ == "__main__":
    unittest.main()
