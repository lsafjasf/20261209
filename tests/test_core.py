import os
import tempfile
import threading
import unittest
from pathlib import Path

from dirpatrol import (
    ForegroundGate,
    Manifest,
    ManifestError,
    SnapshotIncomplete,
    Status,
    build_manifest,
    verify_directory,
)


class PatrolFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.temp.name, "root")
        os.mkdir(self.root)
        self.manifest = os.path.join(self.temp.name, "manifest.db")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def write(self, relative: str, payload: bytes) -> str:
        path = os.path.join(self.root, relative)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as stream:
            stream.write(payload)
        return path

    def snapshot(self, **kwargs: object):
        return build_manifest(self.root, self.manifest, **kwargs)

    def verify(self, **kwargs: object):
        return verify_directory(self.root, self.manifest, **kwargs)


class ExactComparisonTests(PatrolFixture):
    def test_clean_directory_has_zero_false_results(self):
        self.write("small.txt", b"small")
        self.write("nested/large.bin", b"x" * (2 * 1024 * 1024))
        os.mkdir(os.path.join(self.root, "empty-dir"))
        os.symlink("small.txt", os.path.join(self.root, "link"))
        self.write("空 格/文件.txt", b"unicode")

        result = self.snapshot(workers=3)
        self.assertEqual(result.files, 3)
        report = self.verify(workers=3)

        self.assertTrue(report.clean)
        self.assertTrue(report.complete)
        self.assertEqual(report.checked_objects, report.expected_entries)
        self.assertEqual(report.false_positives, 0)
        self.assertEqual(report.false_negatives, 0)
        self.assertEqual(report.anomaly_count, 0)
        self.assertEqual(report.deferred_paths, ())

    def test_same_size_tamper_is_detected_by_digest(self):
        self.write("object.bin", b"trusted!")
        self.snapshot()
        self.write("object.bin", b"tampered")
        report = self.verify()

        self.assertTrue(report.complete)
        self.assertEqual(report.false_positives, 0)
        self.assertEqual(report.false_negatives, 0)
        self.assertEqual(len(report.anomalies), 1)
        anomaly = report.anomalies[0]
        self.assertEqual(anomaly.path, "object.bin")
        self.assertEqual(anomaly.status, Status.CHANGED)
        self.assertNotEqual(anomaly.expected_digest, anomaly.actual_digest)

    def test_missing_object_is_reported_after_confirmation(self):
        self.write("keep", b"keep")
        self.write("gone", b"gone")
        self.snapshot()
        os.unlink(os.path.join(self.root, "gone"))
        report = self.verify()

        self.assertTrue(report.complete)
        self.assertEqual(report.false_negatives, 0)
        self.assertEqual(
            [(item.path, item.status) for item in report.anomalies],
            [("gone", Status.MISSING)],
        )
        counts = report.count_by_status()
        self.assertEqual(counts[Status.MISSING], 1)
        self.assertEqual(counts[Status.OK], 1)

    def test_type_change_is_not_treated_as_content(self):
        self.write("changing", b"regular")
        self.snapshot()
        os.unlink(os.path.join(self.root, "changing"))
        os.mkdir(os.path.join(self.root, "changing"))
        report = self.verify()

        self.assertEqual(len(report.anomalies), 1)
        self.assertEqual(report.anomalies[0].status, Status.TYPE_CHANGED)
        self.assertEqual(report.anomalies[0].expected_kind.value, "file")
        self.assertEqual(report.anomalies[0].actual_kind.value, "directory")

    def test_symlink_retarget_is_detected(self):
        self.write("a", b"a")
        self.write("b", b"b")
        os.symlink("a", os.path.join(self.root, "link"))
        self.snapshot()
        os.unlink(os.path.join(self.root, "link"))
        os.symlink("b", os.path.join(self.root, "link"))
        report = self.verify()
        self.assertEqual(
            [(item.path, item.status) for item in report.anomalies],
            [("link", Status.CHANGED)],
        )

    def test_extra_online_object_is_not_a_false_positive(self):
        self.write("expected", b"expected")
        self.snapshot()
        self.write("new-online-object", b"normal write")
        report = self.verify()
        self.assertTrue(report.clean)
        self.assertEqual(report.ignored_extra_paths, 1)
        self.assertEqual(report.false_positives, 0)

    def test_strict_paths_is_opt_in_for_orphan_detection(self):
        self.write("expected", b"expected")
        self.snapshot()
        self.write("orphan", b"orphan")
        report = self.verify(strict_paths=True)
        self.assertFalse(report.clean)
        self.assertEqual(report.ignored_extra_paths, 0)
        self.assertEqual(
            [(item.path, item.status) for item in report.anomalies],
            [("orphan", Status.UNEXPECTED)],
        )

    def test_empty_file_and_empty_directory_are_covered(self):
        self.write("empty", b"")
        os.mkdir(os.path.join(self.root, "dir"))
        self.snapshot()
        report = self.verify()
        self.assertTrue(report.clean)
        self.assertEqual(report.checked_objects, 2)

    def test_non_utf8_path_is_compared_without_roundtrip_loss(self):
        name = os.fsdecode(b"raw-\xff.bin")
        self.write(name, b"raw bytes")
        self.snapshot()
        report = self.verify()
        self.assertTrue(report.clean)
        self.assertEqual(report.expected_entries, 1)


class StableReadAndManifestTests(PatrolFixture):
    def test_active_foreground_defers_without_anomaly(self):
        self.write("large.bin", b"z" * (1024 * 1024))
        self.snapshot()
        gate = ForegroundGate(quiet_period=0.0, max_defer_seconds=0.01)
        with gate.activity():
            report = self.verify(gate=gate, workers=1)

        self.assertFalse(report.complete)
        self.assertEqual(report.false_positives, 0)
        self.assertGreater(report.false_negatives, 0)
        self.assertEqual(report.anomaly_count, 0)
        self.assertIn("large.bin", report.deferred_paths)

    def test_concurrent_in_place_writer_is_deferred_not_misreported(self):
        size = 8 * 1024 * 1024
        path = self.write("live.bin", b"A" * size)
        self.snapshot(workers=1)
        stop = threading.Event()

        def writer() -> None:
            while not stop.is_set():
                with open(path, "r+b") as stream:
                    stream.seek(0)
                    stream.write(b"Z" * 4096)
                    stream.flush()

        thread = threading.Thread(target=writer, name="live-writer")
        thread.start()
        try:
            report = self.verify(
                workers=1, chunk_size=128 * 1024, max_attempts=3
            )
        finally:
            stop.set()
            thread.join(5)

        self.assertEqual(report.anomalies, ())
        self.assertFalse(report.complete)
        self.assertEqual(report.false_positives, 0)
        self.assertIn("live.bin", report.deferred_paths)

    def test_deferred_snapshot_publishes_nothing_and_keeps_old_manifest(self):
        self.write("first", b"first")
        self.snapshot()
        old_digest = Manifest(self.manifest).lookup("first").digest

        self.write("second", b"s" * (1024 * 1024))
        gate = ForegroundGate(quiet_period=0.0, max_defer_seconds=0.01)
        with gate.activity():
            with self.assertRaises(SnapshotIncomplete):
                self.snapshot(gate=gate, workers=1)

        with Manifest(self.manifest) as opened:
            self.assertEqual(opened.lookup("first").digest, old_digest)
            self.assertIsNone(opened.lookup("second"))

    def test_manifest_destination_inside_root_is_excluded(self):
        self.write("data", b"data")
        inside = os.path.join(self.root, "manifest.db")
        build_manifest(self.root, inside)
        report = verify_directory(self.root, inside)
        self.assertTrue(report.clean)
        self.assertEqual(report.expected_entries, 1)

    def test_incomplete_manifest_flag_is_rejected(self):
        import sqlite3

        self.write("data", b"data")
        self.snapshot()
        with sqlite3.connect(self.manifest) as conn:
            conn.execute("UPDATE meta SET value='0' WHERE key='complete'")
        with self.assertRaises(ManifestError):
            Manifest(self.manifest)

