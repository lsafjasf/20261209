import time
import unittest

from fencing import (
    FencedResource,
    FencingError,
    Instance,
    LeaseCoordinator,
    LeaseExpiredError,
    StaleTokenError,
    TakeoverTimeoutError,
)


def make_pair(ttl: float = 0.3):
    coord = LeaseCoordinator(lease_ttl=ttl)
    resource = FencedResource("disk", coord)
    return coord, resource


class InstanceHandoverTest(unittest.TestCase):
    def test_write_requires_ownership(self) -> None:
        _, resource = make_pair()
        coord = resource.coordinator
        idle = Instance("idle", coord, resource)
        with self.assertRaises(FencingError):
            idle.write("k", "v")

    def test_owner_writes_and_stop_releases_lease(self) -> None:
        coord, resource = make_pair()
        owner = Instance("a", coord, resource)
        owner.start()
        owner.write("k", "v1")
        self.assertEqual(resource.read("k"), "v1")
        owner.stop()
        self.assertIsNone(coord.current_lease(resource.name))

    def test_short_pause_and_resume_keeps_ownership(self) -> None:
        coord, resource = make_pair(ttl=1.0)
        owner = Instance("a", coord, resource)
        owner.start()
        owner.pause()
        time.sleep(0.1)
        owner.resume()  # lease still valid, no exception
        self.assertTrue(owner.is_owner)
        owner.write("k", "still-mine")
        owner.stop()

    def test_paused_old_instance_is_fenced_after_forced_takeover(self) -> None:
        coord, resource = make_pair()
        old = Instance("old", coord, resource)
        old.start()
        old.write("k", "v1")
        old_token = old.token
        old.pause()

        new = Instance("new", coord, resource)
        new.start(force=True)
        new.write("k", "v2")

        # Resumed old instance discovers it lost the lease...
        with self.assertRaises(LeaseExpiredError):
            old.resume()
        self.assertFalse(old.is_owner)
        # ...and cannot write through the instance API...
        with self.assertRaises(FencingError):
            old.write("k", "rogue")
        # ...nor directly with the token it kept while paused.
        with self.assertRaises(StaleTokenError):
            resource.write("k", "old", old_token, "rogue")

        self.assertEqual(resource.read("k"), "v2")
        self.assertEqual(resource.audit_double_writes(), 0)
        new.stop()

    def test_takeover_waits_for_expiry_then_succeeds(self) -> None:
        coord, resource = make_pair(ttl=0.3)
        old = Instance("old", coord, resource)
        old.start()
        old.write("k", "v1")
        old_token = old.token
        old.pause()

        new = Instance("new", coord, resource)
        started = time.monotonic()
        new.start(force=False)
        elapsed = time.monotonic() - started

        # Bounded handover: waited for the old lease, never beyond 5 s.
        self.assertLess(elapsed, 5.0)
        self.assertGreaterEqual(elapsed, 0.2)
        self.assertTrue(new.is_owner)

        new.write("k", "v2")
        with self.assertRaises(StaleTokenError):
            resource.write("k", "old", old_token, "rogue")
        self.assertEqual(resource.read("k"), "v2")
        self.assertEqual(resource.stats.blocked_stale_writes, 1)
        self.assertEqual(resource.audit_double_writes(), 0)
        new.stop()

    def test_takeover_times_out_while_old_keeps_renewing(self) -> None:
        coord, resource = make_pair(ttl=0.3)
        old = Instance("old", coord, resource)
        old.start()

        new = Instance("new", coord, resource)
        with self.assertRaises(TakeoverTimeoutError):
            new.start(force=False, max_wait=0.5)

        # Old owner is untouched and still writing; new owner has no lease.
        self.assertTrue(old.is_owner)
        self.assertFalse(new.is_owner)
        old.write("k", "uninterrupted")
        old.stop()

    def test_repeated_forced_handovers_meet_five_second_sla(self) -> None:
        coord, resource = make_pair(ttl=0.3)
        instances = [
            Instance(f"inst-{i}", coord, resource) for i in range(4)
        ]
        instances[0].start()
        instances[0].write("k", 0)

        max_elapsed = 0.0
        for index, incoming in enumerate(instances[1:], start=1):
            started = time.monotonic()
            incoming.start(force=True)
            max_elapsed = max(max_elapsed, time.monotonic() - started)
            incoming.write("k", index)

        # Every displaced owner keeps a stale token and is fenced for ever.
        for displaced in instances[:-1]:
            with self.assertRaises(FencingError):
                displaced.write("k", -1)
            self.assertFalse(displaced.is_owner)

        self.assertLess(max_elapsed, 5.0)
        self.assertEqual(resource.audit_double_writes(), 0)
        self.assertEqual(resource.stats.blocked_unauthorized_writes, 0)
        holders = {commit.holder for commit in resource.history("k")}
        self.assertEqual(
            holders, {f"inst-{i}" for i in range(4)}
        )
        instances[-1].stop()

    def test_repeated_expiry_handovers_meet_five_second_sla(self) -> None:
        coord, resource = make_pair(ttl=0.3)
        current = Instance("owner-0", coord, resource)
        current.start()
        current.write("k", 0)
        current.pause()

        max_elapsed = 0.0
        for index in range(1, 4):
            incoming = Instance(f"owner-{index}", coord, resource)
            started = time.monotonic()
            incoming.start(force=False)
            max_elapsed = max(max_elapsed, time.monotonic() - started)
            incoming.write("k", index)
            incoming.pause()
            current = incoming

        self.assertLess(max_elapsed, 5.0)
        self.assertEqual(resource.audit_double_writes(), 0)
        self.assertEqual(resource.stats.blocked_stale_writes, 0)
        current.stop()


if __name__ == "__main__":
    unittest.main()
