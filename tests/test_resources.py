"""Resource-contract tests for streaming conversion.

The hard contract for a 10 GB source is peak RSS <= 512 MiB.  The converter
never loads the file or the record set, so RSS is independent of file size;
these tests generate a multi-tens-of-MB fixture and assert the converter
process stays far below the cap and leaves no scratch residue.  The full
10 GB measurement is provided by ``tools/bench_scale.py``.
"""

import json
import os
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from convtool.convert import verify_lossless  # noqa: E402

HARD_RSS_CAP_KB = 512 * 1024
STREAMING_RSS_GUARD_KB = 256 * 1024


def generate_fixture(path: str, target_mb: int) -> int:
    target_bytes = target_mb * 1024 * 1024
    written = 0
    with open(path, "w", encoding="utf-8") as handle:
        i = 0
        while written < target_bytes:
            record = {
                "id": i,
                "tenant": f"tenant-{i % 1000}",
                "name": f"user-{i:010d}",
                "null_field": None if i % 5 == 0 else f"n-{i}",
                "score": i % 100000,
                "ratio": (i % 997) / 3.0,
                "active": i % 2 == 0,
                "x-extension": {"seq": i, "tags": ["a", "b", "c"], "pad": "p" * 64},
                "blob": "z" * 256,
            }
            line = json.dumps(record, ensure_ascii=False) + "\n"
            handle.write(line)
            written += len(line.encode("utf-8"))
            i += 1
    return written


class ResourceTests(unittest.TestCase):
    def test_peak_rss_and_cleanup_on_large_fixture(self):
        scale_mb = int(os.environ.get("CONVTOOL_TEST_SCALE_MB", "32"))
        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "big.jsonl")
            src_bytes = generate_fixture(src, scale_mb)
            out_dir = os.path.join(tmp, "out")
            os.mkdir(out_dir)
            dst = os.path.join(out_dir, "big.rcf")
            report = os.path.join(tmp, "report.json")

            env = dict(os.environ, PYTHONPATH=REPO_ROOT)
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "convtool",
                    "convert",
                    src,
                    dst,
                    "--chunk-mib",
                    "4",
                    "--compress",
                    "zlib",
                    "--report",
                    report,
                ],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=600,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            with open(report, encoding="utf-8") as handle:
                stats = json.load(handle)
            peak_kb = stats["peak_rss_kb"]
            self.assertIsNotNone(peak_kb)
            self.assertLess(
                peak_kb,
                HARD_RSS_CAP_KB,
                msg=f"peak RSS {peak_kb / 1024:.1f} MiB exceeded 512 MiB cap",
            )
            self.assertLess(
                peak_kb,
                STREAMING_RSS_GUARD_KB,
                msg=(
                    f"peak RSS {peak_kb / 1024:.1f} MiB suggests non-streaming "
                    "behavior"
                ),
            )
            self.assertEqual(stats["input_bytes"], src_bytes)
            self.assertGreater(stats["records"], 1000)

            result = verify_lossless(src, dst)
            self.assertTrue(result.ok, msg=result.mismatches[:3])

            self.assertEqual(
                sorted(os.listdir(out_dir)),
                ["big.rcf"],
                msg="output directory must contain only the published file",
            )

    def test_tiny_chunks_keep_memory_bounded(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "tiny.jsonl")
            generate_fixture(src, 4)
            dst = os.path.join(tmp, "tiny.rcf")
            report = os.path.join(tmp, "report.json")
            env = dict(os.environ, PYTHONPATH=REPO_ROOT)
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "convtool",
                    "convert",
                    src,
                    dst,
                    "--chunk-bytes",
                    "4096",
                    "--report",
                    report,
                ],
                cwd=REPO_ROOT,
                env=env,
                capture_output=True,
                text=True,
                timeout=300,
            )
            self.assertEqual(proc.returncode, 0, msg=proc.stderr)
            with open(report, encoding="utf-8") as handle:
                stats = json.load(handle)
            self.assertLess(stats["peak_rss_kb"], HARD_RSS_CAP_KB)
            self.assertGreater(stats["chunks"], 10)
            self.assertTrue(verify_lossless(src, dst).ok)
            self.assertFalse(
                [n for n in os.listdir(tmp) if n.endswith((".convstage", ".convlock"))]
            )


if __name__ == "__main__":
    unittest.main()
