from __future__ import annotations

import glob
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

from dpatch import PatchError, apply_patch, create_patch, hash_file, rollback_patch
from dpatch import apply as apply_module


ROOT = Path(__file__).resolve().parents[1]


def _write(path: Path, data: bytes) -> None:
    path.write_bytes(data)


def _edit_blocks(data: bytes, edits: int, block: int = 4096,
                 seed: int = 1) -> bytes:
    result = bytearray(data)
    rng = random.Random(seed)
    for offset in sorted(rng.sample(range(0, len(data) - block, block), edits)):
        result[offset:offset + block] = rng.randbytes(block)
    return bytes(result)


class DpatchTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="dpatch-test-"))
        self.base = self.tmp / "base.bin"
        self.target = self.tmp / "target.bin"
        self.patch = self.tmp / "change.dpatch"

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _build(self, base: bytes, target: bytes, block: int = 4096) -> None:
        _write(self.base, base)
        _write(self.target, target)
        create_patch(self.base, self.target, self.patch, block)

    def test_round_trip_and_idempotence(self) -> None:
        base = os.urandom(1 << 20)
        target = _edit_blocks(base, 8, seed=99)
        self._build(base, target)
        first = apply_patch(self.base, self.patch)
        self.assertEqual(first.status, "applied")
        self.assertEqual(hash_file(self.base), hash_file(self.target))
        second = apply_patch(self.base, self.patch)
        self.assertEqual(second.status, "already_applied")
        self.assertEqual(hash_file(self.base), hash_file(self.target))

    def test_insert_delete_and_empty_files(self) -> None:
        base = os.urandom(200_000)
        target = b"inserted" + base[:50_000] + base[70_000:] + b"tail"
        self._build(base, target)
        apply_patch(self.base, self.patch)
        self.assertEqual(self.base.read_bytes(), target)

        empty_base = self.tmp / "empty-base"
        empty_target = self.tmp / "empty-target"
        empty_patch = self.tmp / "empty.patch"
        _write(empty_base, b"")
        _write(empty_target, b"")
        create_patch(empty_base, empty_target, empty_patch)
        apply_patch(empty_base, empty_patch)
        self.assertEqual(empty_base.read_bytes(), b"")

    def test_corrupt_patch_never_commits(self) -> None:
        base = os.urandom(256_000)
        target = _edit_blocks(base, 4, seed=3)
        self._build(base, target)
        payload = bytearray(self.patch.read_bytes())
        payload[len(payload) // 2] ^= 0x80
        self.patch.write_bytes(payload)
        before = hash_file(self.base)
        with self.assertRaises(PatchError):
            apply_patch(self.base, self.patch)
        self.assertEqual(hash_file(self.base), before)

    def test_truncated_patch_and_destination_conflict(self) -> None:
        base = os.urandom(128_000)
        target = _edit_blocks(base, 2, seed=5)
        self._build(base, target)
        truncated = self.tmp / "truncated.patch"
        truncated.write_bytes(self.patch.read_bytes()[:-10])
        before = hash_file(self.base)
        with self.assertRaises(PatchError):
            apply_patch(self.base, truncated)
        self.assertEqual(hash_file(self.base), before)

        output = self.tmp / "unrelated.bin"
        _write(output, os.urandom(128_000))
        output_before = hash_file(output)
        with self.assertRaises(PatchError):
            apply_patch(self.base, self.patch, output_path=output)
        self.assertEqual(hash_file(output), output_before)

    def test_output_path_and_rollback(self) -> None:
        base = os.urandom(512_000)
        target = _edit_blocks(base, 5, seed=11)
        self._build(base, target)
        output = self.tmp / "output.bin"
        result = apply_patch(self.base, self.patch, output_path=output)
        self.assertEqual(result.status, "applied")
        self.assertEqual(output.read_bytes(), target)
        before = hash_file(self.base)
        apply_patch(self.base, self.patch)
        self.assertEqual(hash_file(self.base), hash_file(self.target))
        rollback_patch(self.base, self.patch)
        self.assertEqual(hash_file(self.base), before)

    def test_concurrent_readers_only_see_old_or_new(self) -> None:
        base = os.urandom(8 << 20)
        target = _edit_blocks(base, 8, seed=12)
        self._build(base, target)
        expected = {hash_file(self.base)[1], hash_file(self.target)[1]}
        observed: set[str] = set()
        errors: list[BaseException] = []
        stop = threading.Event()

        def read_loop() -> None:
            while not stop.is_set():
                try:
                    observed.add(hash_file(self.base)[1])
                except BaseException as exc:
                    errors.append(exc)
                    return

        thread = threading.Thread(target=read_loop)
        thread.start()
        try:
            apply_patch(self.base, self.patch)
        finally:
            stop.set()
            thread.join(timeout=5)
        self.assertFalse(errors)
        self.assertTrue(observed.issubset(expected))

    def test_concurrent_applies_are_serialized(self) -> None:
        base = os.urandom(4 << 20)
        target = _edit_blocks(base, 6, seed=21)
        self._build(base, target)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(
                lambda _: apply_patch(self.base, self.patch), range(4)
            ))
        statuses = [result.status for result in results]
        self.assertEqual(statuses.count("applied"), 1)
        self.assertEqual(statuses.count("already_applied"), 3)
        self.assertEqual(hash_file(self.base), hash_file(self.target))

    def test_reflink_prefilled_path(self) -> None:
        base = os.urandom(1 << 20)
        target = _edit_blocks(base, 4, seed=31)
        self._build(base, target)

        def fake_reflink(src_fd: int, dst_fd: int) -> bool:
            size = os.fstat(src_fd).st_size
            apply_module._copy_range(src_fd, dst_fd, 0, 0, size)
            return True

        with mock.patch.object(
            apply_module, "_try_reflink", side_effect=fake_reflink
        ):
            result = apply_patch(self.base, self.patch)
        self.assertEqual(result.temporary_mode, "reflink")
        self.assertEqual(hash_file(self.base), hash_file(self.target))

    def test_sigkill_leaves_source_or_complete_target(self) -> None:
        base = os.urandom(32 << 20)
        target = os.urandom(len(base))
        self._build(base, target)
        before = hash_file(self.base)[1]
        after = hash_file(self.target)[1]
        proc = subprocess.Popen(
            [sys.executable, "-m", "dpatch", "apply",
             str(self.base), str(self.patch)],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        temp_pattern = str(self.tmp / f".{self.base.name}.dpatch-out-*")
        deadline = time.monotonic() + 8
        killed = False
        while time.monotonic() < deadline:
            if glob.glob(temp_pattern):
                os.kill(proc.pid, signal.SIGKILL)
                killed = True
                break
            if proc.poll() is not None:
                break
            time.sleep(0.001)
        proc.wait(timeout=8)
        current = hash_file(self.base)[1]
        self.assertIn(current, {before, after})
        if killed and current == before:
            self.assertFalse(self.base.with_name(
                self.base.name + ".dpatch-state.json"
            ).exists())
        apply_patch(self.base, self.patch)
        self.assertEqual(hash_file(self.base)[1], after)


if __name__ == "__main__":
    unittest.main()
