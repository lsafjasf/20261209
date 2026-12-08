"""Disk-sharing and non-blocking rollback guarantees."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from saferelease import ReleaseManager
from saferelease.fsutil import remove_tree
from tests.helpers import payload, read_marker


class DiskOverheadTest(unittest.TestCase):
    def test_unchanged_content_does_not_duplicate_on_disk(self):
        files = 96
        size = 128 * 1024
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"),
                retain_versions=2,
                auto_gc=False,
                sync=False,
            )
            base = {
                f"file-{i:04d}.dat": payload("BASE", f"file-{i:04d}", size)
                for i in range(files)
            }
            manager.publish(base)

            previous = base
            for revision in range(2):
                changed = dict(previous)
                start = revision * 8
                for index in range(start, start + 8):
                    name = f"file-{index:04d}.dat"
                    changed[name] = payload(f"R{revision}", name, size)
                manager.publish(changed)
                previous = changed
                manager.gc()
                stats = manager.disk_stats()
                self.assertLessEqual(stats.extra_ratio, 0.10, stats)
                logical = manager.current().total_bytes
                self.assertGreaterEqual(logical, files * size)
            manager.close()


class RollbackTest(unittest.TestCase):
    def test_rollback_rebuilds_evicted_version_quickly(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"), auto_gc=False, sync=False
            )
            v1 = {
                f"file-{i:04d}.dat": payload("ONE", f"file-{i:04d}", 4096)
                for i in range(120)
            }
            v2 = dict(v1)
            v2["file-0000.dat"] = payload("TWO", "file-0000.dat", 4096)
            first = manager.publish(v1)
            manager.publish(v2)

            # Simulate an evicted immutable tree; manifest and blobs remain.
            remove_tree(str(manager._version_dir(first.version)))
            started = time.perf_counter()
            restored = manager.rollback()
            elapsed = time.perf_counter() - started
            self.assertLess(elapsed, 2.5)
            self.assertEqual(restored.version, first.version)
            with manager.snapshot() as snap:
                self.assertEqual(snap.version, first.version)
                self.assertEqual(len(list(snap.iter_files())), 120)
                self.assertEqual(read_marker(snap.read("file-0000.dat")), "ONE")
            manager.close()

    def test_slow_rebuild_does_not_block_current_readers(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"), auto_gc=False, sync=False
            )
            v1 = {
                f"file-{i:04d}.dat": payload("ONE", f"file-{i:04d}", 8192)
                for i in range(32)
            }
            v2 = dict(v1)
            v2["file-0000.dat"] = payload("TWO", "file-0000.dat", 8192)
            first = manager.publish(v1)
            manager.publish(v2)
            remove_tree(str(manager._version_dir(first.version)))

            original = manager._rebuild_version

            def slow_rebuild(version: str, *, timeout: float) -> str:
                time.sleep(1.2)
                return original(version, timeout=timeout)

            manager._rebuild_version = slow_rebuild  # type: ignore[method-assign]
            stop = threading.Event()
            seen: list[str] = []
            gaps: list[float] = []

            def reader() -> None:
                last = time.perf_counter()
                while not stop.is_set():
                    with manager.snapshot() as snap:
                        read_marker(snap.read("file-0000.dat"))
                        seen.append(snap.version)
                    now = time.perf_counter()
                    gaps.append(now - last)
                    last = now

            thread = threading.Thread(target=reader)
            thread.start()
            time.sleep(0.2)
            started = time.perf_counter()
            rolled = manager.rollback()
            rollback_seconds = time.perf_counter() - started
            time.sleep(0.2)
            stop.set()
            thread.join(timeout=5)
            manager.close()

            self.assertGreaterEqual(rollback_seconds, 1.0)
            self.assertLess(rolled.switch_seconds, 0.500)
            self.assertEqual(rolled.version, first.version)
            self.assertGreater(len(seen), 100)
            self.assertIn(rolled.version, seen)
            # Rollback preparation keeps serving the previous current version.
            self.assertLess(max(gaps), 0.150, max(gaps))


if __name__ == "__main__":
    unittest.main()
