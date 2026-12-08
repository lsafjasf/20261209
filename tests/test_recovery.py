"""Crash / restart / leftover guarantees.

Two layers:

* deterministic fault injection at every RCF frame boundary (the
  ``CONVTOOL_FAULT_AFTER_FRAME`` seam calls ``os._exit(137)`` exactly like
  SIGKILL after the frame reached the OS);
* real ``SIGKILL`` delivered at random times during a larger conversion.

In every case a restarted conversion (or ``convtool recover``) finishes the
job, the result is lossless, and no ``*.convstage`` / ``*.convlock`` residue
remains.
"""

import json
import os
import random
import subprocess
import sys
import tempfile
import time
import unittest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from convtool.convert import convert_rcf_to_jsonl, verify_lossless  # noqa: E402
from convtool.model import same_value  # noqa: E402
from convtool.rcf import scan_rcf  # noqa: E402


def build_fixture(directory: str, name: str = "in.jsonl", records: int = 1500) -> str:
    random.seed(7)
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        for i in range(records):
            record = {
                "id": i,
                "tenant": f"tenant-{i % 41}",
                "name": f"user-{i:07d}",
                "null_field": None if i % 3 == 0 else f"value-{i}",
                "types": {
                    "i": i,
                    "f": i / 7.0,
                    "b": i % 2 == 0,
                    "s": str(i),
                    "big": 10 ** 40 + i,
                },
                "x-vendor-ext": {
                    "seq": i,
                    "tags": [f"t{j % 5}" for j in range(4)],
                    "meta": {"k": f"v{i}"},
                },
                "blob": "y" * 180,
            }
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    return path


def read_jsonl(path):
    with open(path, "rb") as handle:
        return [json.loads(line) for line in handle if line.strip()]


class RecoveryTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name
        self.src = build_fixture(self.dir)
        self.dst = os.path.join(self.dir, "out.rcf")
        self.env = dict(os.environ, PYTHONPATH=REPO_ROOT)

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, *args, env_extra=None, timeout=120):
        env = dict(self.env)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [sys.executable, "-m", "convtool", *args],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def assert_clean_directory(self, *allowed):
        leftovers = [
            name
            for name in os.listdir(self.dir)
            if name.endswith((".convstage", ".convlock"))
        ]
        self.assertEqual(leftovers, [], msg=f"leftover artifacts: {leftovers}")

    def assert_final_output_good(self):
        self.assertTrue(os.path.exists(self.dst))
        scan = scan_rcf(self.dst)
        self.assertTrue(scan.complete, msg=scan.error)
        self.assertTrue(scan.totals_consistent())
        result = verify_lossless(self.src, self.dst)
        self.assertTrue(result.ok, msg=result.mismatches)
        back = os.path.join(self.dir, "back.jsonl")
        convert_rcf_to_jsonl(self.dst, back)
        original = read_jsonl(self.src)
        restored = read_jsonl(back)
        self.assertEqual(len(original), len(restored))
        self.assertTrue(all(same_value(a, b) for a, b in zip(original, restored)))
        self.assert_clean_directory()


class FrameBoundaryCrashMatrixTests(RecoveryTestBase):
    def test_crash_after_each_frame_then_restart(self):
        chunk_bytes = 8192
        for fault_index in range(16):
            with self.subTest(fault_after_frame=fault_index):
                first = self.run_cli(
                    "convert",
                    self.src,
                    self.dst,
                    "--chunk-bytes",
                    str(chunk_bytes),
                env_extra={"CONVTOOL_FAULT_AFTER_FRAME": str(fault_index)},
                )
                if first.returncode == 0:
                    # The fixture had fewer frames than the fault index: the
                    # run completed before the seam could fire.
                    self.assertTrue(os.path.exists(self.dst), msg=first.stderr)
                    continue
                self.assertEqual(
                    first.returncode,
                    137,
                    msg=f"fault run failed: rc={first.returncode}\n{first.stderr}",
                )
                stage = self.dst + ".convstage"
                self.assertTrue(os.path.exists(stage), "stage must survive crash")
                self.assertFalse(os.path.exists(self.dst), "final output must not be published")

                restart = self.run_cli(
                    "convert",
                    self.src,
                    self.dst,
                    "--chunk-bytes",
                    str(chunk_bytes),
                    "--report",
                    os.path.join(self.dir, f"report-{fault_index}.json"),
                )
                self.assertEqual(restart.returncode, 0, msg=restart.stderr)
                with open(
                    os.path.join(self.dir, f"report-{fault_index}.json"), encoding="utf-8"
                ) as handle:
                    report = json.load(handle)
                self.assertIn(report["recovery"], ("resumed", "recovered-complete"))
                self.assert_final_output_good()
                # Reset for the next matrix iteration with a fresh destination.
                for name in os.listdir(self.dir):
                    if name.startswith("out.rcf"):
                        os.remove(os.path.join(self.dir, name))

    def test_recover_command_resumes_crashed_stage(self):
        first = self.run_cli(
            "convert",
            self.src,
            self.dst,
            "--chunk-bytes",
            "8192",
            env_extra={"CONVTOOL_FAULT_AFTER_FRAME": "3"},
        )
        self.assertEqual(first.returncode, 137, msg=first.stderr)
        self.assertTrue(os.path.exists(self.dst + ".convstage"))

        recovered = self.run_cli("recover", self.dir)
        self.assertEqual(recovered.returncode, 0, msg=recovered.stderr)
        self.assertIn("resumed", recovered.stdout)
        self.assert_final_output_good()

    def test_crash_after_end_is_published_by_recover(self):
        first = self.run_cli(
            "convert",
            self.src,
            self.dst,
            "--chunk-bytes",
            "8192",
            env_extra={"CONVTOOL_FAULT_AFTER_END": "1"},
        )
        self.assertEqual(first.returncode, 137, msg=first.stderr)
        stage = self.dst + ".convstage"
        self.assertTrue(os.path.exists(stage))
        scan = scan_rcf(stage)
        self.assertTrue(scan.complete)
        self.assertTrue(scan.totals_consistent())
        self.assertFalse(os.path.exists(self.dst))

        recovered = self.run_cli("recover", self.dir)
        self.assertEqual(recovered.returncode, 0, msg=recovered.stderr)
        self.assertIn("published-complete", recovered.stdout)
        self.assert_final_output_good()


class BlankLineOffsetTests(RecoveryTestBase):
    def test_blank_lines_across_crash_keep_contiguous_offsets(self):
        blank_src = os.path.join(self.dir, "blanks.jsonl")
        with open(blank_src, "w", encoding="utf-8") as handle:
            for i in range(800):
                if i % 6 == 0:
                    handle.write("\n")
                handle.write(json.dumps({"i": i, "p": "y" * 100}) + "\n")

        blank_dst = os.path.join(self.dir, "blanks.rcf")
        crashed = self.run_cli(
            "convert", blank_src, blank_dst, "--chunk-bytes", "4096",
            env_extra={"CONVTOOL_FAULT_AFTER_FRAME": "2"},
        )
        self.assertEqual(crashed.returncode, 137, msg=crashed.stderr)

        restarted = self.run_cli(
            "convert", blank_src, blank_dst, "--chunk-bytes", "4096"
        )
        self.assertEqual(restarted.returncode, 0, msg=restarted.stderr)
        scan = scan_rcf(blank_dst)
        self.assertTrue(scan.complete, msg=scan.error)
        self.assertTrue(scan.totals_consistent())
        result = verify_lossless(blank_src, blank_dst)
        self.assertTrue(result.ok, msg=result.mismatches[:3])
        leftovers = [
            n for n in os.listdir(self.dir)
            if n.startswith("blanks.rcf.")
        ]
        self.assertEqual(leftovers, [], msg=leftovers)


class RecoverySweepAndLockTests(RecoveryTestBase):
    def test_recover_removes_unresumable_and_stale_lock(self):
        garbage_stage = os.path.join(self.dir, "junk.rcf.convstage")
        with open(garbage_stage, "wb") as handle:
            handle.write(b"not an rcf stage at all" * 10)
        stale_lock = os.path.join(self.dir, "junk.rcf.convlock")
        with open(stale_lock, "w") as handle:
            handle.write("999999\n")
        # A lock with no companion stage is swept by the lock pass.
        orphan_lock = os.path.join(self.dir, "orphan.rcf.convlock")
        with open(orphan_lock, "w") as handle:
            handle.write("999999\n")

        result = self.run_cli("recover", self.dir)
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("removed-unresumable", result.stdout)
        self.assertIn("removed-stale-lock", result.stdout)
        self.assertFalse(os.path.exists(garbage_stage))
        self.assertFalse(os.path.exists(stale_lock))
        self.assertFalse(os.path.exists(orphan_lock))

    def test_recover_purge_deletes_every_stage(self):
        stage = os.path.join(self.dir, "x.rcf.convstage")
        with open(stage, "wb") as handle:
            handle.write(b"x")
        result = self.run_cli("recover", self.dir, "--purge")
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertIn("purged", result.stdout)
        self.assertFalse(os.path.exists(stage))

    def test_reverse_conversion_rebuilds_stale_stage(self):
        rcf_src = os.path.join(self.dir, "forward.rcf")
        from convtool.convert import convert_jsonl_to_rcf

        convert_jsonl_to_rcf(self.src, rcf_src, chunk_target=8192)
        jsonl_dst = os.path.join(self.dir, "back.jsonl")
        stale_stage = jsonl_dst + ".convstage"
        with open(stale_stage, "wb") as handle:
            handle.write(b'{"partial": true}\n{"broken')
        with open(jsonl_dst + ".convlock", "w") as handle:
            handle.write("1\n")

        result = self.run_cli("convert", rcf_src, jsonl_dst)
        self.assertEqual(result.returncode, 0, msg=result.stderr)
        self.assertTrue(verify_lossless(self.src, rcf_src).ok)
        restored = read_jsonl(jsonl_dst)
        original = read_jsonl(self.src)
        self.assertEqual(len(restored), len(original))
        self.assertTrue(all(same_value(a, b) for a, b in zip(original, restored)))
        self.assertFalse(os.path.exists(stale_stage))
        self.assertFalse(os.path.exists(jsonl_dst + ".convlock"))

    def test_live_lock_blocks_second_converter(self):
        lock_path = self.dst + ".convlock"
        holder_code = (
            "import fcntl,os,sys,time;"
            "fd=os.open(sys.argv[1],os.O_RDWR|os.O_CREAT,0o600);"
            "fcntl.flock(fd,fcntl.LOCK_EX);"
            "print('ready',flush=True);"
            "time.sleep(8)"
        )
        holder = subprocess.Popen(
            [sys.executable, "-c", holder_code, lock_path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            ready = holder.stdout.readline()
            self.assertIn("ready", ready)
            blocked = self.run_cli(
                "convert", self.src, self.dst, "--chunk-bytes", "8192", timeout=30
            )
            self.assertEqual(blocked.returncode, 3, msg=blocked.stdout + blocked.stderr)
            self.assertIn("busy", blocked.stderr)
        finally:
            holder.terminate()
            try:
                holder.wait(timeout=5)
            except subprocess.TimeoutExpired:
                holder.kill()
                holder.wait(timeout=5)
            if holder.stdout is not None:
                holder.stdout.close()
            if holder.stderr is not None:
                holder.stderr.close()


class RealSigkillTests(RecoveryTestBase):
    def test_random_sigkill_then_restart(self):
        big_src = build_fixture(self.dir, name="big.jsonl", records=26000)
        big_dst = os.path.join(self.dir, "big.rcf")
        env = dict(self.env)
        for iteration in range(3):
            with self.subTest(iteration=iteration):
                proc = subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "convtool",
                        "convert",
                        big_src,
                        big_dst,
                        "--chunk-bytes",
                        "131072",
                    ],
                    cwd=REPO_ROOT,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                kill_delay = random.uniform(0.03, 0.22)
                time.sleep(kill_delay)
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=10)
                    crashed = True
                else:
                    proc.wait(timeout=60)
                    crashed = proc.returncode != 0
                if proc.stdout is not None:
                    proc.stdout.close()
                if proc.stderr is not None:
                    proc.stderr.close()

                if crashed and not os.path.exists(big_dst):
                    self.assertTrue(os.path.exists(big_dst + ".convstage"))
                    restart = subprocess.run(
                        [
                            sys.executable,
                            "-m",
                            "convtool",
                            "convert",
                            big_src,
                            big_dst,
                            "--chunk-bytes",
                            "131072",
                        ],
                        cwd=REPO_ROOT,
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=180,
                    )
                    self.assertEqual(restart.returncode, 0, msg=restart.stderr)

                self.assertTrue(os.path.exists(big_dst))
                result = verify_lossless(big_src, big_dst)
                self.assertTrue(result.ok, msg=result.mismatches[:3])
                leftovers = [
                    n
                    for n in os.listdir(self.dir)
                    if n.startswith("big.rcf.")
                    and n.endswith((".convstage", ".convlock"))
                ]
                self.assertEqual(leftovers, [], msg=leftovers)


if __name__ == "__main__":
    unittest.main()
