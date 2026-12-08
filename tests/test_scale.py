import os
import tempfile
import unittest

from dirpatrol import ForegroundGate, build_manifest, verify_directory


class LargeDirectoryTests(unittest.TestCase):
    def test_thousands_of_objects_are_all_classified(self):
        with tempfile.TemporaryDirectory() as temp:
            root = os.path.join(temp, "root")
            os.mkdir(root)
            expected = 2_400
            for index in range(expected):
                directory = os.path.join(root, f"bucket-{index // 100:02d}")
                os.makedirs(directory, exist_ok=True)
                with open(os.path.join(directory, f"{index:06d}.obj"), "wb") as stream:
                    stream.write(bytes([index & 0xFF]) * 32)

            manifest = os.path.join(temp, "manifest.db")
            build_manifest(root, manifest, workers=8)

            for index in range(0, expected, 24):
                path = os.path.join(
                    root,
                    f"bucket-{index // 100:02d}",
                    f"{index:06d}.obj",
                )
                os.unlink(path)

            report = verify_directory(root, manifest, workers=8)
            removed = len(range(0, expected, 24))
            self.assertTrue(report.complete)
            self.assertEqual(report.false_negatives, 0)
            self.assertEqual(report.checked_objects, report.expected_entries)
            self.assertEqual(report.anomaly_count, removed)
            self.assertEqual(
                sum(1 for item in report.anomalies if item.status.value == "missing"),
                removed,
            )

    def test_foreground_trip_finishes_quickly_over_many_files(self):
        with tempfile.TemporaryDirectory() as temp:
            root = os.path.join(temp, "root")
            os.mkdir(root)
            for index in range(400):
                with open(os.path.join(root, f"{index:04d}"), "wb") as stream:
                    stream.write(b"x" * 128)
            manifest = os.path.join(temp, "manifest.db")
            build_manifest(root, manifest, workers=8)

            gate = ForegroundGate(quiet_period=0.0, max_defer_seconds=0.01)
            with gate.activity():
                report = verify_directory(root, manifest, workers=8, gate=gate)
            self.assertFalse(report.complete)
            self.assertEqual(report.anomalies, ())
            self.assertGreater(len(report.deferred_paths), 1)

