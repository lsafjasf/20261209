import os
import tempfile
import unittest

from graceful.task_store import LeaseLost, TaskStore


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TaskStoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.dir = tempfile.mkdtemp()
        self.db = os.path.join(self.dir, "tasks.db")
        self.store = TaskStore(self.db, lease_ttl=10.0, clock=self.clock)

    def tearDown(self) -> None:
        self.store.close()

    def test_claim_is_atomic_and_exclusive(self) -> None:
        self.store.enqueue("5", task_id="t1")
        first = self.store.claim("w1")
        second = self.store.claim("w2")
        self.assertIsNotNone(first)
        self.assertIsNone(second, "task already leased must not be claimable")
        self.assertEqual(first.owner, "w1")
        self.assertEqual(first.fencing_token, 1)

    def test_concurrent_claims_single_winner(self) -> None:
        for index in range(50):
            self.store.enqueue("1", task_id=f"t{index}")
        winners = []

        def worker(owner: str) -> None:
            while True:
                task = self.store.claim(owner)
                if task is None:
                    return
                winners.append((task.id, owner, task.fencing_token))

        threads = [__import__("threading").Thread(target=worker, args=(f"w{i}",))
                   for i in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        task_ids = [task_id for task_id, _o, _t in winners]
        self.assertEqual(len(task_ids), 50)
        self.assertEqual(len(set(task_ids)), 50, "no task claimed twice")

    def test_expired_lease_is_reclaimable_with_new_token(self) -> None:
        self.store.enqueue("5", task_id="t1")
        first = self.store.claim("w1")
        self.assertEqual(first.fencing_token, 1)
        # w1 dies hard without releasing. Lease expires after ttl.
        self.clock.advance(10.1)
        second = self.store.claim("w2")
        self.assertIsNotNone(second)
        self.assertEqual(second.owner, "w2")
        self.assertEqual(second.fencing_token, 2)

        # The zombie's later writes are rejected by the fencing token.
        with self.assertRaises(LeaseLost):
            self.store.record_effect("t1", 1, 1, "zombie write")
        with self.assertRaises(LeaseLost):
            self.store.heartbeat("t1", "w1", 1)

    def test_graceful_release_makes_task_claimable_immediately(self) -> None:
        self.store.enqueue("5", task_id="t1")
        first = self.store.claim("w1")
        self.store.save_checkpoint("t1", "w1", first.fencing_token, 3)
        self.store.release("t1", "w1", first.fencing_token)

        second = self.store.claim("w2")
        self.assertIsNotNone(second)
        self.assertEqual(second.checkpoint, 3, "takeover resumes at checkpoint")
        self.assertEqual(second.fencing_token, 2)

    def test_effects_are_idempotent_per_step(self) -> None:
        self.store.enqueue("5", task_id="t1")
        task = self.store.claim("w1")
        wrote_first = self.store.record_effect("t1", 1, task.fencing_token, "r")
        wrote_again = self.store.record_effect("t1", 1, task.fencing_token, "r")
        self.assertTrue(wrote_first)
        self.assertFalse(wrote_again, "replayed step must be a no-op")
        self.assertEqual(self.store.effect_count("t1"), 1)

    def test_enqueue_is_idempotent_on_task_id(self) -> None:
        first = self.store.enqueue("5", task_id="dup")
        second = self.store.enqueue("9", task_id="dup")
        self.assertEqual(first, second)
        self.assertEqual(self.store.get("dup").payload, "5")

    def test_checkpoint_requires_ownership(self) -> None:
        self.store.enqueue("5", task_id="t1")
        task = self.store.claim("w1")
        self.clock.advance(10.1)
        other = self.store.claim("w2")
        self.assertEqual(other.fencing_token, 2)
        with self.assertRaises(LeaseLost):
            self.store.save_checkpoint("t1", "w1", task.fencing_token, 4)


if __name__ == "__main__":
    unittest.main()
