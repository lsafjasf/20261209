"""A reader must never observe a mixture of two releases."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from saferelease import ReleaseManager
from tests.helpers import read_marker, write_tree


class AtomicVisibilityTest(unittest.TestCase):
    FILES = 24
    SIZE = 4096

    def test_concurrent_readers_never_mix_versions(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = os.path.join(tmp, "store")
            source_a = write_tree(os.path.join(tmp, "a"), "A", self.FILES, self.SIZE)
            source_b = write_tree(os.path.join(tmp, "b"), "B", self.FILES, self.SIZE)
            stop = threading.Event()
            errors: list[str] = []
            observations = {"A": 0, "B": 0, "snapshots": 0}
            lock = threading.Lock()

            manager = ReleaseManager(store, retain_versions=2, sync=False)
            manager.publish(source_a)

            def publisher() -> None:
                source = source_b
                while not stop.is_set():
                    manager.publish(source)
                    source = source_a if source == source_b else source_b

            def reader() -> None:
                while not stop.is_set():
                    with manager.snapshot() as snap:
                        markers = {
                            read_marker(snap.read(name))
                            for name in snap.iter_files()
                        }
                        if len(markers) != 1:
                            errors.append(f"mixed markers: {sorted(markers)}")
                        marker = next(iter(markers))
                        with lock:
                            observations[marker] += 1
                            observations["snapshots"] += 1

            threads = [threading.Thread(target=publisher)]
            threads += [threading.Thread(target=reader) for _ in range(8)]
            for thread in threads:
                thread.start()
            time.sleep(2.0)
            stop.set()
            for thread in threads:
                thread.join(timeout=5)
            manager.close()

            self.assertEqual(errors, [])
            self.assertGreater(observations["snapshots"], 500)
            self.assertGreater(observations["A"], 0)
            self.assertGreater(observations["B"], 0)

    def test_snapshot_pins_one_immutable_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"), auto_gc=False, sync=False
            )
            v1 = write_tree(os.path.join(tmp, "v1"), "ONE", 4, 2048)
            v2 = write_tree(os.path.join(tmp, "v2"), "TWO", 4, 2048)
            manager.publish(v1)
            with manager.snapshot() as snap:
                published = manager.publish(v2)
                self.assertEqual(read_marker(snap.read("file-0000.dat")), "ONE")
                manager.gc()
                self.assertEqual(read_marker(snap.read("file-0003.dat")), "ONE")
            self.assertNotEqual(snap.version, published.version)
            manager.close()

    def test_gc_preserves_pinned_version_manifest_and_blobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"),
                retain_versions=2,
                auto_gc=False,
                sync=False,
            )
            first = manager.publish(write_tree(os.path.join(tmp, "v1"), "ONE", 3, 2048))
            manager.publish(write_tree(os.path.join(tmp, "v2"), "TWO", 3, 2048))
            manager.publish(write_tree(os.path.join(tmp, "v3"), "THREE", 3, 2048))

            pinned = manager.snapshot(first.version)
            try:
                stats = manager.gc()
                self.assertGreaterEqual(stats.skipped_pinned, 1)
                self.assertTrue(
                    manager._manifest_path(first.version).is_file()
                )
                self.assertEqual(
                    read_marker(pinned.read("file-0000.dat")), "ONE"
                )
                restored = manager.rollback(version=first.version)
                self.assertEqual(restored.version, first.version)
                self.assertEqual(
                    read_marker(pinned.read("file-0001.dat")), "ONE"
                )
            finally:
                pinned.close()
            manager.close()

    def test_direct_current_link_is_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(os.path.join(tmp, "store"), sync=False)
            info = manager.publish(write_tree(os.path.join(tmp, "v1"), "ONE", 3, 2048))
            self.assertTrue(manager.current_path.is_symlink())
            self.assertEqual(
                os.readlink(manager.current_path),
                f"versions/{info.version}",
            )
            with manager.snapshot() as snap:
                self.assertEqual(snap.file_count, 3)
            manager.close()


if __name__ == "__main__":
    unittest.main()
