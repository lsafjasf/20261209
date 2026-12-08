import unittest

from fencing import (
    FencedResource,
    LeaseCoordinator,
    ManualClock,
    NotOwnerError,
    StaleTokenError,
)


class FencedResourceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = ManualClock()
        self.coord = LeaseCoordinator(lease_ttl=10.0, clock=self.clock)
        self.resource = FencedResource("disk", self.coord)
        self.key = "block-42"

    def _grant(self, holder: str, force: bool = False):
        return self.coord.acquire(
            self.resource.name, holder, force=force
        )

    def test_holder_can_write_and_read_back(self) -> None:
        lease = self._grant("a")
        commit = self.resource.write(self.key, "a", lease.token, "v1")
        self.assertEqual(commit.holder, "a")
        self.assertEqual(self.resource.read(self.key), "v1")
        self.assertEqual(self.resource.stats.accepted_writes, 1)

    def test_stale_owner_is_fenced_after_takeover(self) -> None:
        old = self._grant("old")
        self.resource.write(self.key, "old", old.token, "v1")

        new = self._grant("new", force=True)
        self.resource.write(self.key, "new", new.token, "v2")

        # Old instance resumes and retries with its retained token:
        # blocked both by the high-water mark and by the coordinator.
        with self.assertRaises(StaleTokenError):
            self.resource.write(self.key, "old", old.token, "rogue")

        self.assertEqual(self.resource.read(self.key), "v2")
        self.assertEqual(self.resource.stats.blocked_stale_writes, 1)
        self.assertEqual(self.resource.stats.blocked_unauthorized_writes, 0)

    def test_old_owner_fenced_even_before_new_owner_writes(self) -> None:
        old = self._grant("old")
        new = self._grant("new", force=True)
        # New owner has not written yet, but the coordinator already
        # invalidated the old token — no overlap window exists.
        with self.assertRaises((StaleTokenError, NotOwnerError)):
            self.resource.write(self.key, "old", old.token, "rogue")
        self.assertGreaterEqual(
            self.resource.stats.blocked_stale_writes
            + self.resource.stats.blocked_unauthorized_writes,
            1,
        )
        self.resource.write(self.key, "new", new.token, "v1")
        self.assertEqual(self.resource.read(self.key), "v1")

    def test_unknown_token_is_unauthorized(self) -> None:
        self._grant("a")
        with self.assertRaises(NotOwnerError):
            self.resource.write(self.key, "intruder", 999, "x")
        self.assertEqual(self.resource.stats.blocked_unauthorized_writes, 1)
        self.assertEqual(self.resource.stats.accepted_writes, 0)

    def test_expired_lease_token_is_rejected(self) -> None:
        lease = self._grant("a")
        self.clock.advance(10.1)
        with self.assertRaises(NotOwnerError):
            self.resource.write(self.key, "a", lease.token, "late")

    def test_zero_double_writes_under_interleaved_attempts(self) -> None:
        old = self._grant("old")
        self.resource.write(self.key, "old", old.token, 1)
        new = self._grant("new", force=True)

        # Interleave stale and valid writes many times.
        for i in range(10):
            with self.assertRaises(StaleTokenError):
                self.resource.write(self.key, "old", old.token, i)
            self.resource.write(self.key, "new", new.token, i)

        history = self.resource.history(self.key)
        tokens = [commit.token for commit in history]
        self.assertEqual(tokens, sorted(tokens))
        self.assertEqual(len(set(tokens)), 2)
        self.assertEqual(
            [commit.holder for commit in history].count("old"), 1
        )
        self.assertEqual(self.resource.audit_double_writes(), 0)
        self.assertEqual(self.resource.stats.blocked_stale_writes, 10)


if __name__ == "__main__":
    unittest.main()
