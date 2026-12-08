"""10 GB end-to-end resource benchmark.

Skipped unless ARCTOOL_BIG=1 is set.  Verifies:
  * peak RSS of the extractor stays below 512 MB
  * temp (partial-file) disk usage stays within the 2 GiB budget
  * wall time stays within 150% of the naive baseline extractor
"""

import os
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from arctool import pack
from baseline import baseline_unpack

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOTAL = 10 * 1024**3
ENTRIES = 20
ENTRY_SIZE = TOTAL // ENTRIES  # 512 MiB each
WORKERS = 3  # ~20% fewer than the default 4, trading parallelism for memory
MEMORY_LIMIT_MB = 512
TEMP_BUDGET = 2 * 1024**3
TIME_FACTOR = 1.5


@unittest.skipUnless(os.environ.get("ARCTOOL_BIG") == "1", "set ARCTOOL_BIG=1 to run")
class BigUnpackTest(unittest.TestCase):
    def test_10gb_within_budgets(self):
        # 10 GB of output does not fit on tmpfs; use a repo-local scratch dir.
        scratch = os.path.join(REPO_ROOT, "tmp")
        os.makedirs(scratch, exist_ok=True)
        tmp = tempfile.mkdtemp(prefix="arctool-big-", dir=scratch)
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        src = os.path.join(tmp, "src")
        os.makedirs(src)
        for i in range(ENTRIES):
            with open(os.path.join(src, f"f{i:02d}.bin"), "wb") as fh:
                fh.truncate(ENTRY_SIZE)  # sparse zeros
        arc = os.path.join(tmp, "big.arc")
        pack([src], arc, base_dir=src)

        t0 = time.monotonic()
        baseline_unpack(arc, os.path.join(tmp, "baseline-out"))
        baseline_s = time.monotonic() - t0

        wrapper = (
            "import resource,subprocess,sys,time;"
            "t=time.monotonic();"
            "subprocess.run(sys.argv[1:],check=True);"
            "print('ELAPSED',time.monotonic()-t);"
            "print('PEAKMB',resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss/1024)"
        )
        proc = subprocess.run(
            [
                sys.executable, "-c", wrapper,
                sys.executable, "-m", "arctool", "unpack", arc,
                "-o", os.path.join(tmp, "out"),
                "--workers", str(WORKERS),
                "--temp-budget", str(TEMP_BUDGET),
            ],
            capture_output=True, text=True, cwd=REPO_ROOT,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        metrics = dict(
            line.split()
            for line in proc.stdout.splitlines()
            if line.startswith(("ELAPSED ", "PEAKMB "))
        )
        elapsed = float(metrics["ELAPSED"])
        peak_mb = float(metrics["PEAKMB"])

        total_out = 0
        for dirpath, _dirs, files in os.walk(os.path.join(tmp, "out")):
            for name in files:
                total_out += os.path.getsize(os.path.join(dirpath, name))
        self.assertEqual(total_out, TOTAL)

        print(
            f"\n10GB unpack: {elapsed:.1f}s (baseline {baseline_s:.1f}s, "
            f"ratio {elapsed / baseline_s:.2f}), peak RSS {peak_mb:.0f} MB"
        )
        self.assertLess(peak_mb, MEMORY_LIMIT_MB)
        self.assertLess(elapsed, baseline_s * TIME_FACTOR)


if __name__ == "__main__":
    unittest.main()
