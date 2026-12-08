import threading
import time
import unittest

from fencing import (
    LeaseCoordinator,
    LeaseExpiredError,
    ManualClock,
    TakeoverTimeoutError,
)


class CoordinatorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = ManualClock()
        self.coord = LeaseCoordinator(lease_ttl=10.0, clock=self.clock)
        self.resource = "volume-1"

    def test_tokens_are_strictly_monotonic(self) -> None:
        first = self.coord.acquire(self.resource, "a")
        second = self.coord.acquire(self.resource, "a")
        third = self.coord.acquire(self.resource, "b", force=True)
        self.assertLess(first.token, second.token)
        self.assertLess(second.token, third.token)

    def test_only_one_active_lease_exists(self) -> None:
        self.coord.acquire(self.resource, "a")
        self.coord.acquire(self.resource, "b", force=True)
        lease = self.coord.current_lease(self.resource)
        self.assertIsNotNone(lease)
        self.assertEqual(lease.holder, "b")
        self.assertFalse(self.coord.is_valid_token(self.resource, 1))
        self.assertTrue(self.coord.is_valid_token(self.resource, lease.token))

    def test_takeover_waits_for_expiry_then_succeeds(self) -> None:
        old = self.coord.acquire(self.resource, "old")
        result = {}

        def take_over() -> None:
            try:
                result["lease"] = self.coord.acquire(
                    self.resource, "new", max_wait=20.0
                )
            except Exception as exc:  # pragma: no cover - failure path
                result["error"] = exc

        thread = threading.Thread(target=take_over)
        thread.start()

        # Still inside the TTL: nobody else can own the resource.
        self.clock.advance(9.0)
        self.coord.wake()
        thread.join(timeout=0.2)
        self.assertTrue(thread.is_alive())
        self.assertEqual(self.coord.current_lease(self.resource).holder, "old")

        # Lease expires; the bounded waiter must be granted immediately.
        self.clock.advance(2.0)
        self.coord.wake()
        thread.join(timeout=1.0)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", result)
        new_lease = result["lease"]
        self.assertEqual(new_lease.holder, "new")
        self.assertGreater(new_lease.token, old.token)
        self.assertFalse(
            self.coord.is_valid_token(self.resource, old.token)
        )

    def test_takeover_wait_is_bounded_by_deadline(self) -> None:
        self.coord.acquire(self.resource, "old")
        begin = time.monotonic()
        with self.assertRaises(TakeoverTimeoutError):
            self.coord.acquire(self.resource, "new", max_wait=0.05)
        # The deadline is enforced even though the ManualClock never
        # advances — the real-time backstop prevents infinite waiting.
        self.assertLess(time.monotonic() - begin, 1.0)
        # Old owner is untouched after the bounded wait gives up.
        self.assertEqual(self.coord.current_lease(self.resource).holder, "old")

    def test_default_takeover_deadline_is_five_seconds(self) -> None:
        self.assertEqual(LeaseCoordinator.DEFAULT_MAX_TAKEOVER_WAIT, 5.0)

    def test_forced_takeover_revokes_immediately(self) -> None:
        old = self.coord.acquire(self.resource, "old")
        new = self.coord.acquire(self.resource, "new", force=True)
        self.assertGreater(new.token, old.token)
        self.assertEqual(self.coord.current_lease(self.resource).holder, "new")
        self.assertFalse(
            self.coord.is_valid_token(self.resource, old.token)
        )

    def test_renew_extends_lease_and_renewal_fails_after_loss(self) -> None:
        lease = self.coord.acquire(self.resource, "a")
        self.clock.advance(9.0)
        renewed = self.coord.renew(self.resource, "a", lease.token)
        self.assertEqual(renewed.token, lease.token)
        self.assertGreater(renewed.expires_at, lease.expires_at)

        self.coord.acquire(self.resource, "b", force=True)
        with self.assertRaises(LeaseExpiredError):
            self.coord.renew(self.resource, "a", lease.token)

    def test_expired_lease_is_purged_and_resource_becomes_free(self) -> None:
        lease = self.coord.acquire(self.resource, "a")
        self.clock.advance(10.1)
        self.assertIsNone(self.coord.current_lease(self.resource))
        self.assertFalse(
            self.coord.is_valid_token(self.resource, lease.token)
        )
        new = self.coord.acquire(self.resource, "b")
        self.assertEqual(new.holder, "b")

    def test_release_allows_immediate_reacquisition(self) -> None:
        lease = self.coord.acquire(self.resource, "a")
        self.coord.release(self.resource, "a", lease.token)
        self.assertIsNone(self.coord.current_lease(self.resource))
        new = self.coord.acquire(self.resource, "b")
        self.assertEqual(new.holder, "b")


if __name__ == "__main__":
    unittest.main()
