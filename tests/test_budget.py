import os
import tempfile
import time
import unittest

from graceful.lifecycle import Instance
from graceful.task_store import TaskStore
from graceful.timings import PRODUCTION, Timings


class BudgetTest(unittest.TestCase):
    def test_production_phases_fit_inside_45_seconds(self) -> None:
        phases = (
            PRODUCTION.discovery_grace
            + PRODUCTION.request_drain
            + PRODUCTION.task_drain
        )
        self.assertLessEqual(phases, PRODUCTION.hard_deadline,
                             "drain phases must leave margin under the cap")
        self.assertEqual(PRODUCTION.hard_deadline, 45.0)
        # Heartbeats must land well inside the lease window.
        self.assertLess(PRODUCTION.heartbeat_interval * 2, PRODUCTION.lease_ttl)

    def test_never_ending_task_still_decommissions_on_time(self) -> None:
        timings = Timings(
            hard_deadline=1.0, discovery_grace=0.05, request_drain=0.2,
            task_drain=0.3, lease_ttl=0.4, heartbeat_interval=0.1,
        )
        tmp = tempfile.mkdtemp()
        db_path = os.path.join(tmp, "tasks.db")

        first = Instance("old", db_path, timings=timings,
                         step_duration=0.02).start()
        # A deliberately enormous task: it cannot finish in any drain window.
        task_id = first.store.enqueue("1000000")
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            task = first.store.get(task_id)
            if task.state == "RUNNING" and task.checkpoint >= 2:
                break
            time.sleep(0.01)
        self.assertGreaterEqual(first.store.get(task_id).checkpoint, 2)

        start = time.monotonic()
        report = first.decommission()
        elapsed = time.monotonic() - start

        self.assertTrue(report["within_budget"])
        self.assertLess(elapsed, timings.hard_deadline + 0.1)

        # The unfinished task was handed back to the queue, never dropped.
        store = TaskStore(db_path, lease_ttl=timings.lease_ttl)
        task = store.get(task_id)
        self.assertEqual(task.state, "QUEUED")
        self.assertIsNone(task.owner)
        self.assertGreater(task.checkpoint, 0, "progress was persisted")
        store.close()
        first.close()


if __name__ == "__main__":
    unittest.main()
