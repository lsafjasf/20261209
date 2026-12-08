import os
import tempfile
import time
import unittest

from graceful.drain import DrainCoordinator
from graceful.task_store import TaskStore
from graceful.timings import Timings
from graceful.worker import Worker


class WorkerHandoffTest(unittest.TestCase):
    def setUp(self) -> None:
        self.timings = Timings(
            hard_deadline=2.0, discovery_grace=0.05, request_drain=0.2,
            task_drain=0.5, lease_ttl=0.4, heartbeat_interval=0.1,
        )
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "tasks.db")

    def _store(self) -> TaskStore:
        return TaskStore(self.db, lease_ttl=self.timings.lease_ttl)

    def test_graceful_handoff_resumes_without_duplicate_steps(self) -> None:
        store_a = self._store()
        coord_a = DrainCoordinator(self.timings)
        worker_a = Worker("A", store_a, coord_a, step_duration=0.01)
        task_id = store_a.enqueue("30")
        worker_a.start()

        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            task = store_a.get(task_id)
            if task.state == "RUNNING" and task.checkpoint >= 5:
                break
            time.sleep(0.01)
        checkpoint_at_handoff = store_a.get(task_id).checkpoint

        # Decommission A: it must release at the next step boundary.
        coord_a.begin_drain()
        worker_a.stop(timeout=1.0)
        coord_a.mark_stopped()

        handed = store_a.get(task_id)
        self.assertEqual(handed.state, "QUEUED")
        self.assertIsNone(handed.owner)
        self.assertGreaterEqual(handed.checkpoint, checkpoint_at_handoff)

        # B takes over and finishes the remaining steps exactly once.
        store_b = self._store()
        coord_b = DrainCoordinator(self.timings)
        worker_b = Worker("B", store_b, coord_b, step_duration=0.01)
        worker_b.start()

        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if store_b.get(task_id).state == "DONE":
                break
            time.sleep(0.02)
        worker_b.stop(timeout=1.0)

        task = store_b.get(task_id)
        self.assertEqual(task.state, "DONE")
        effects = store_b.effects(task_id)
        steps = [step for step, _token, _result in effects]
        self.assertEqual(len(steps), 30)
        self.assertEqual(len(set(steps)), 30, "no step executed twice")

        store_a.close()
        store_b.close()

    def test_hard_crash_is_covered_by_lease_expiry(self) -> None:
        store_a = self._store()
        coord_a = DrainCoordinator(self.timings)
        worker_a = Worker("A", store_a, coord_a, step_duration=0.01)
        task_id = store_a.enqueue("120")
        worker_a.start()

        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if store_a.get(task_id).state == "RUNNING":
                break
            time.sleep(0.01)

        # Simulate SIGKILL: the worker loop is killed without ever calling
        # release()/complete(), and its connection drops. The task row stays
        # RUNNING with an unexpired lease; only lease expiry can free it.
        worker_a._stopped.set()  # type: ignore[attr-defined]
        worker_a._thread.join(timeout=1.0)  # type: ignore[attr-defined]
        self.assertEqual(store_a.get(task_id).state, "RUNNING",
                         "crash path must not rely on graceful release")
        store_a.close()

        store_b = self._store()
        coord_b = DrainCoordinator(self.timings)
        worker_b = Worker("B", store_b, coord_b, step_duration=0.01)
        # Before lease expiry B must not steal the task.
        self.assertIsNone(store_b.claim("B"))

        time.sleep(self.timings.lease_ttl + 0.05)
        worker_b.start()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            if store_b.get(task_id).state == "DONE":
                break
            time.sleep(0.02)
        worker_b.stop(timeout=1.0)

        task = store_b.get(task_id)
        self.assertEqual(task.state, "DONE")
        effects = store_b.effects(task_id)
        steps = [step for step, _token, _result in effects]
        self.assertEqual(len(set(steps)), len(steps))
        self.assertEqual(len(steps), 120)
        store_b.close()


if __name__ == "__main__":
    unittest.main()
