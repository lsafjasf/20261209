import os
import tempfile
import unittest
from datetime import datetime

from dirpatrol import (
    ForegroundGate,
    JobStore,
    MaintenanceWindow,
    PatrolRunner,
    build_manifest,
)


class SchedulerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = os.path.join(self.temp.name, "root")
        os.mkdir(self.root)
        self.manifest = os.path.join(self.temp.name, "manifest.db")
        with open(os.path.join(self.root, "data"), "wb") as stream:
            stream.write(b"data")
        build_manifest(self.root, self.manifest)
        self.state = os.path.join(self.temp.name, "state.json")

    def tearDown(self) -> None:
        self.temp.cleanup()

    def test_deferral_survives_store_reload(self):
        store = JobStore(self.state)
        job = store.defer(self.root, self.manifest, after_seconds=60)
        loaded = JobStore(self.state).jobs()
        self.assertEqual(len(loaded), 1)
        self.assertEqual(loaded[0].job_id, job.job_id)
        self.assertEqual(loaded[0].status, "pending")
        self.assertEqual(JobStore(self.state).due(job.due_at - 1), [])

    def test_due_clean_job_is_marked_complete(self):
        store = JobStore(self.state)
        job = store.defer(self.root, self.manifest)
        runner = PatrolRunner(store)
        results = runner.run_due(now=job.due_at + 1)
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0].report.clean)
        self.assertEqual(results[0].job.status, "clean")

    def test_unstable_job_is_rescheduled_not_reported_as_anomaly(self):
        store = JobStore(self.state)
        job = store.defer(self.root, self.manifest)
        gate = ForegroundGate(quiet_period=0.0, max_defer_seconds=0.01)
        runner = PatrolRunner(
            store,
            retry_seconds=10,
            verify_options={"workers": 1, "gate": gate},
        )
        with gate.activity():
            result = runner.run_due(now=job.due_at + 1)[0]
        self.assertEqual(result.job.status, "deferred")
        self.assertIsNotNone(result.deferred_until)
        self.assertIsNotNone(result.report)
        self.assertEqual(result.report.anomalies, ())
        self.assertEqual(result.report.false_positives, 0)

    def test_maintenance_window_crosses_midnight(self):
        window = MaintenanceWindow.parse("23:00-01:00")
        self.assertTrue(window.allows(datetime(2026, 12, 9, 23, 30)))
        self.assertTrue(window.allows(datetime(2026, 12, 10, 0, 30)))
        self.assertFalse(window.allows(datetime(2026, 12, 10, 12, 0)))
        opening = window.next_open(datetime(2026, 12, 10, 12, 0))
        self.assertEqual(opening, datetime(2026, 12, 10, 23, 0))

    def test_outside_window_only_defers(self):
        store = JobStore(self.state)
        job = store.defer(self.root, self.manifest)
        window = MaintenanceWindow.parse("02:00-03:00")
        runner = PatrolRunner(store, window=window, retry_seconds=30)
        result = runner.run_due(
            now=datetime(2026, 12, 9, 12, 0).timestamp()
        )[0]
        self.assertEqual(result.job.status, "deferred")
        self.assertIsNone(result.report)
        self.assertEqual(result.job.last_error, "outside maintenance window")

