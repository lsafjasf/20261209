import collections
import os
import tempfile
import time
import unittest

from fencework.errors import LeaseLost
from fencework.store import FAILED, LEASED, SUCCEEDED, Store
from fencework.worker import LeaseGuard, Worker


class WorkerTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(os.path.join(self.tmp.name, "fw.db"))

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()


class HappyPathTests(WorkerTestBase):
    def test_drain_executes_each_task_once(self) -> None:
        seen: list[str] = []

        def handler(payload: bytes, guard: LeaseGuard) -> None:
            guard.commit_effect(lambda: seen.append(guard.task_id) or b"ok")

        for idx in range(25):
            self.store.enqueue(f"t{idx}", str(idx).encode())
        worker = Worker(self.store, handler, concurrency=3, lease_ms=5000)
        self.assertTrue(worker.run_until_idle(idle_timeout_s=1.0))
        self.assertEqual(set(seen), {f"t{idx}" for idx in range(25)})
        self.assertEqual(len(seen), 25)
        self.assertEqual(max(collections.Counter(seen).values()), 1)
        stats = self.store.stats()
        self.assertEqual(stats["tasks"].get(SUCCEEDED), 25)
        self.assertEqual(stats["effects"], 25)


class TakeoverTests(WorkerTestBase):
    def test_expired_lease_is_taken_over_without_duplicate_effect(self) -> None:
        # 短租约 + 慢处理器：第一个 worker 必然失权
        self.store.enqueue("slow", b"payload")
        holders: list[int] = []

        def slow_handler(payload: bytes, guard: LeaseGuard) -> None:
            holders.append(guard.epoch)
            time.sleep(0.45)

            def side_effect() -> bytes:
                return b"done"

            guard.commit_effect(side_effect)

        first = Worker(
            self.store, slow_handler, worker_id="w1",
            concurrency=1, lease_ms=120, heartbeat_ms=40,
        )
        first.start()
        time.sleep(0.3)
        first.stop(timeout=2)

        # 租约过期后新进程接管并完成
        def fast_handler(payload: bytes, guard: LeaseGuard) -> bytes:
            holders.append(guard.epoch)
            return guard.commit_effect(lambda: b"done") or b"done"

        second = Worker(
            self.store, fast_handler, worker_id="w2",
            concurrency=1, lease_ms=5000,
        )
        self.assertTrue(second.run_until_idle(idle_timeout_s=1.0))
        self.assertEqual(len(holders), 2)
        self.assertNotEqual(holders[0], holders[1])
        stats = self.store.stats()
        self.assertEqual(stats["tasks"].get(SUCCEEDED), 1)
        self.assertEqual(stats["effects"], 1)

    def test_heartbeat_loss_marks_guard_and_blocks_effect(self) -> None:
        self.store.enqueue("t1", b"x")
        lease = self.store.claim("w1", lease_ms=200)
        guard = LeaseGuard(self.store, lease)
        time.sleep(0.25)  # 租约过期并被“另一进程”接管
        new_lease = self.store.claim("w2", lease_ms=2000)
        self.assertEqual(new_lease.task_id, "t1")
        self.assertFalse(self.store.renew(lease.task_id, lease.epoch, 2000))
        guard.mark_lost()
        with self.assertRaises(LeaseLost):
            guard.commit_effect(lambda: b"should-not-happen")
        self.assertEqual(self.store.effect_count(), 0)

    def test_repeated_guard_check_is_mandatory(self) -> None:
        self.store.enqueue("t1", b"x")
        lease = self.store.claim("w1", 5000)
        guard = LeaseGuard(self.store, lease)
        guard.check()  # 持有期间通过
        # 模拟失权：手动改库令 epoch 失效
        self.store._c.execute(
            "UPDATE tasks SET epoch = epoch + 100 WHERE id = ?", ("t1",)
        )
        with self.assertRaises(LeaseLost):
            guard.check()
        self.assertFalse(guard.alive)


class FailureTests(WorkerTestBase):
    def test_failures_retry_then_dead_letter(self) -> None:
        attempts: list[int] = []

        def always_fail(payload: bytes, guard: LeaseGuard) -> None:
            attempts.append(guard.attempt)
            raise RuntimeError("nope")

        self.store.enqueue("doomed", b"x", max_attempts=3)
        worker = Worker(
            self.store, always_fail, concurrency=1,
            lease_ms=5000, retry_backoff_ms=10,
        )
        self.assertTrue(worker.run_until_idle(idle_timeout_s=1.0))
        self.assertEqual(attempts, [1, 2, 3])
        stats = self.store.stats()["tasks"]
        self.assertEqual(stats.get(FAILED), 1)
        self.assertEqual(stats.get(LEASED), 0)
        self.assertEqual(worker.dead_lettered, 1)

    def test_cancel_does_not_skip_ownership_checks(self) -> None:
        self.store.enqueue("t1", b"x")
        lease = self.store.claim("w1", 5000)
        guard = LeaseGuard(self.store, lease)
        guard.cancel()
        with self.assertRaises(LeaseLost):
            guard.check()


if __name__ == "__main__":
    unittest.main()
