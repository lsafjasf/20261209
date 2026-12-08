"""Crash debris must never become visible."""

from __future__ import annotations

import os
import tempfile
import unittest

from saferelease import ReleaseManager, RollbackError
from saferelease.fsutil import remove_tree
from tests.helpers import payload, read_marker


class RecoveryTest(unittest.TestCase):
    def test_stale_staging_and_tmp_are_discarded(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = os.path.join(tmp, "store")
            manager = ReleaseManager(store, auto_gc=False, sync=False)
            info = manager.publish({"file": payload("ONE", "file", 4096)})
            manager.close()

            staging = os.path.join(store, "staging", "release-partial")
            os.makedirs(staging)
            with open(os.path.join(staging, "half.dat"), "wb") as handle:
                handle.write(b"half")
            with open(os.path.join(store, "tmp", "torn-state"), "wb") as handle:
                handle.write(b"{not json")

            reopened = ReleaseManager(store, auto_gc=False, sync=False)
            self.assertEqual(os.listdir(os.path.join(store, "staging")), [])
            with reopened.snapshot() as snap:
                self.assertEqual(snap.version, info.version)
                self.assertEqual(read_marker(snap.read("file")), "ONE")
            reopened.close()

    def test_missing_current_falls_back_to_previous_on_open(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = os.path.join(tmp, "store")
            manager = ReleaseManager(store, auto_gc=False, sync=False)
            first = manager.publish({"file": payload("ONE", "file", 4096)})
            second = manager.publish({"file": payload("TWO", "file", 4096)})
            manager.close()

            remove_tree(str(os.path.join(store, "versions", second.version)))
            reopened = ReleaseManager(store, auto_gc=False, sync=False)
            current = reopened.current()
            self.assertIsNotNone(current)
            self.assertEqual(current.version, first.version)
            with reopened.snapshot() as snap:
                self.assertEqual(read_marker(snap.read("file")), "ONE")
            reopened.close()

    def test_failed_rollback_keeps_current_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = os.path.join(tmp, "store")
            manager = ReleaseManager(store, auto_gc=False, sync=False)
            first = manager.publish({"file": payload("ONE", "file", 4096)})
            second = manager.publish({"file": payload("TWO", "file", 4096)})

            # Destroy everything rollback would need, leaving history only.
            remove_tree(str(os.path.join(store, "versions", first.version)))
            os.unlink(os.path.join(store, "manifests", f"{first.version}.json.gz"))
            with self.assertRaises(RollbackError):
                manager.rollback()
            current = manager.current()
            self.assertEqual(current.version, second.version)
            with manager.snapshot() as snap:
                self.assertEqual(read_marker(snap.read("file")), "TWO")
            manager.close()


class SourceTreeTest(unittest.TestCase):
    def test_directories_symlinks_and_nested_files_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = os.path.join(tmp, "source")
            os.makedirs(os.path.join(source, "nested", "deeper"))
            with open(os.path.join(source, "nested", "deeper", "file.txt"), "wb") as h:
                h.write(b"nested-data")
            os.symlink("nested/deeper/file.txt", os.path.join(source, "link"))

            manager = ReleaseManager(
                os.path.join(tmp, "store"), auto_gc=False, sync=False
            )
            info = manager.publish(source)
            self.assertEqual(info.file_count, 1)
            with manager.snapshot() as snap:
                self.assertEqual(snap.read("nested/deeper/file.txt"), b"nested-data")
                self.assertIn("nested", snap.listdir())
                self.assertIn("link", snap.listdir())
            manager.close()


if __name__ == "__main__":
    unittest.main()
