import os
import tempfile
import unittest

from fencework.errors import FenceViolation
from fencework.store import (
    DEFAULT_MAX_ATTEMPTS,
    FAILED,
    LEASED,
    PENDING,
    SUCCEEDED,
    Store,
)


class FakeClock:
    def __init__(self, start_ms: int = 1_000_000) -> None:
        self.now = start_ms

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


class StoreTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.clock = FakeClock()
        self.store = Store(
            os.path.join(self.tmp.name, "fw.db"), clock_ms=self.clock
        )

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()


class ClaimAndLeaseTests(StoreTestBase):
    def test_claim_advances_epoch_and_marks_leased(self) -> None:
        self.store.enqueue("t1", b"hello")
        lease = self.store.claim("w1", lease_ms=1000)
        self.assertIsNotNone(lease)
        assert lease is not None
        self.assertEqual(lease.task_id, "t1")
        self.assertEqual(lease.payload, b"hello")
        self.assertEqual(lease.attempt, 1)
        self.assertEqual(lease.epoch, 1)
        self.assertEqual(lease.lease_expires_ms, self.clock.now + 1000)

    def test_claim_returns_none_when_empty(self) -> None:
        self.assertIsNone(self.store.claim("w1", 1000))

    def test_epochs_are_monotonic_across_claims(self) -> None:
        for idx in range(20):
            self.store.enqueue(f"t{idx}", b"x")
        epochs = [self.store.claim("w", 1000).epoch for _ in range(20)]
        self.assertEqual(epochs, list(range(1, 21)))

    def test_not_before_delays_but_does_not_cancel_dispatch(self) -> None:
        self.store.enqueue("future", b"x", not_before_ms=self.clock.now + 500)
        self.assertIsNone(self.store.claim("w", 1000))
        self.clock.advance(500)
        self.assertIsNotNone(self.store.claim("w", 1000))

    def test_renew_requires_matching_epoch(self) -> None:
        self.store.enqueue("t1", b"x")
        first = self.store.claim("w1", 1000)
        self.clock.advance(1001)  # 租约过期
        second = self.store.claim("w2", 1000)
        self.assertIsNotNone(second)
        # 旧 epoch 续租必须失败，新 epoch 续租成功
        self.assertFalse(self.store.renew(first.task_id, first.epoch, 1000))
        self.assertTrue(self.store.renew(second.task_id, second.epoch, 1000))

    def test_owns_checks_epoch_and_expiry(self) -> None:
        self.store.enqueue("t1", b"x")
        lease = self.store.claim("w1", 1000)
        self.assertTrue(self.store.owns(lease.task_id, lease.epoch))
        self.clock.advance(1001)
        self.assertFalse(self.store.owns(lease.task_id, lease.epoch))


class FenceTests(StoreTestBase):
    def _takeover(self, task_id: str):
        first = self.store.claim("w1", 1000)
        self.clock.advance(1001)
        second = self.store.claim("w2", 1000)
        self.assertEqual(second.task_id, task_id)
        self.assertNotEqual(first.epoch, second.epoch)
        return first, second

    def test_stale_epoch_cannot_commit_effect(self) -> None:
        self.store.enqueue("t1", b"x")
        first, _ = self._takeover("t1")
        with self.assertRaises(FenceViolation):
            self.store.commit_effect("t1", first.epoch, "effect:t1", b"r")

    def test_effect_is_idempotent_per_task_key(self) -> None:
        self.store.enqueue("t1", b"x")
        lease = self.store.claim("w1", 1000)
        self.assertTrue(
            self.store.commit_effect("t1", lease.epoch, "effect:t1", b"r1")
        )
        # 同一任务的重复提交（含接管后的新 epoch）不再生效
        self.clock.advance(1001)
        new_lease = self.store.claim("w2", 1000)
        self.assertFalse(
            self.store.commit_effect("t1", new_lease.epoch, "effect:t1", b"r2")
        )
        self.assertEqual(self.store.effect_count(), 1)

    def test_complete_ignores_stale_epoch(self) -> None:
        self.store.enqueue("t1", b"x")
        first, second = self._takeover("t1")
        self.assertFalse(self.store.complete("t1", first.epoch))
        self.assertTrue(self.store.complete("t1", second.epoch))
        stats = self.store.stats()["tasks"]
        self.assertEqual(stats.get(SUCCEEDED), 1)
        self.assertEqual(stats.get(LEASED), 0)

    def test_fail_retries_then_dead_letters(self) -> None:
        self.store.enqueue("t1", b"x", max_attempts=2)
        first = self.store.claim("w1", 1000)
        status = self.store.fail("t1", first.epoch, "boom", retry_backoff_ms=100)
        self.assertEqual(status, PENDING)
        self.clock.advance(101)
        second = self.store.claim("w2", 1000)
        self.assertEqual(second.attempt, 2)
        status = self.store.fail("t1", second.epoch, "boom again", 100)
        self.assertEqual(status, FAILED)
        self.assertIsNone(self.store.claim("w3", 1000))

    def test_takeover_prefers_expired_lease_over_new_task(self) -> None:
        self.store.enqueue("expired", b"a")
        held = self.store.claim("w1", 1000)
        self.store.enqueue("fresh", b"b")
        self.clock.advance(1001)
        taken = self.store.claim("w2", 1000)
        self.assertEqual(taken.task_id, "expired")
        self.assertGreater(taken.epoch, held.epoch)

    def test_default_max_attempts_constant(self) -> None:
        self.assertEqual(DEFAULT_MAX_ATTEMPTS, 5)


if __name__ == "__main__":
    unittest.main()
