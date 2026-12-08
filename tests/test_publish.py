"""Failed publishes stay invisible; successful switches are fast."""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from saferelease import PublishError, ReleaseManager
from tests.helpers import payload, read_marker, write_tree


class PublishFailureTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = os.path.join(self.tmp.name, "store")
        self.manager = ReleaseManager(
            self.store, auto_gc=False, sync=False
        )
        self.source_one = write_tree(
            os.path.join(self.tmp.name, "one"), "ONE", 6, 4096
        )
        self.first = self.manager.publish(self.source_one)

    def tearDown(self) -> None:
        self.manager.close()
        self.tmp.cleanup()

    def assert_only_first_version_visible(self) -> None:
        current = self.manager.current()
        self.assertIsNotNone(current)
        self.assertEqual(current.version, self.first.version)
        with self.manager.snapshot() as snap:
            self.assertEqual(snap.version, self.first.version)
            self.assertEqual(read_marker(snap.read("file-0000.dat")), "ONE")
        versions = sorted(os.listdir(os.path.join(self.store, "versions")))
        self.assertEqual(versions, [self.first.version])
        manifests = sorted(os.listdir(os.path.join(self.store, "manifests")))
        self.assertEqual(manifests, [f"{self.first.version}.json.gz"])
        self.assertEqual(os.listdir(os.path.join(self.store, "staging")), [])

    def test_failure_at_every_publish_stage_is_invisible(self):
        source_two = {
            f"file-{i:04d}.dat": payload("TWO", f"file-{i:04d}", 4096)
            for i in range(6)
        }
        for failpoint in ("after_first_file", "before_swap", "before_commit"):
            with self.subTest(failpoint=failpoint):
                with self.assertRaises(PublishError):
                    self.manager.publish(source_two, _failpoint=failpoint)
                self.assert_only_first_version_visible()

    def test_missing_source_is_invisible(self):
        with self.assertRaises(PublishError):
            self.manager.publish(os.path.join(self.tmp.name, "absent"))
        self.assert_only_first_version_visible()

    def test_invalid_manifest_digest_is_invisible(self):
        source_two = {"a": b"new"}
        with self.assertRaises(PublishError):
            self.manager.publish(source_two, _failpoint="before_commit")
        self.assert_only_first_version_visible()

    def test_version_id_collision_is_rejected(self):
        with self.assertRaises(PublishError):
            self.manager.publish({"a": b"x"}, version=self.first.version)
        self.assert_only_first_version_visible()


class SwitchLatencyTest(unittest.TestCase):
    def test_switch_stays_under_500_ms_even_for_a_large_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            manager = ReleaseManager(
                os.path.join(tmp, "store"),
                retain_versions=2,
                auto_gc=False,
                sync=True,
            )
            size = 64 * 1024
            v1 = {
                f"file-{i:04d}.dat": payload("ONE", f"file-{i:04d}", size)
                for i in range(200)
            }
            v2 = dict(v1)
            v2["file-0000.dat"] = payload("TWO", "file-0000.dat", size)
            manager.publish(v1)
            started = time.perf_counter()
            second = manager.publish(v2)
            total = time.perf_counter() - started
            self.assertLess(second.switch_seconds, 0.500)
            self.assertLess(total, 2.0)

            rolled = manager.rollback()
            self.assertLess(rolled.switch_seconds, 0.500)
            manager.close()


if __name__ == "__main__":
    unittest.main()
