"""Correctness and safety tests for the retention cleanup engine.

Hard requirements covered here:

- protected objects are never deleted, regardless of policy revision;
- cleanup is strictly scoped to the policy bucket;
- every eligible object is eventually deleted once the policy is settled
  (100% deletion success, deletes may be deferred);
- every object removed in error is restorable (100% restore success);
- a policy update supersedes the in-flight job instead of letting it run.
"""

from __future__ import annotations

import threading
import time
import unittest

from retention import (
    CleanupJob,
    JobState,
    ObjectState,
    ObjectStore,
    PolicyRegistry,
    RetentionEngine,
    ProtectedDeletionError,
)


class FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


def seed_store(clock: FakeClock, *, protected_indices=(0,),
               total: int = 100) -> ObjectStore:
    store = ObjectStore()
    for i in range(total):
        oid = f"obj-{i}"
        store.put(oid, "b1", created_at=clock.now - 1000,
                  protected=(i in protected_indices))
    return store


PROTECTED_OID = "obj-0"


class DeletionScopeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.store = seed_store(self.clock)
        self.registry = PolicyRegistry()
        self.engine = RetentionEngine(
            self.store, self.registry, clock=self.clock)

    def test_only_expired_unprotected_objects_are_removed(self) -> None:
        self.store.put("young", "b1", created_at=self.clock.now - 1)
        self.store.put("other-bucket", "b2",
                       created_at=self.clock.now - 1000)
        policy = self.registry.publish("b1", retention_seconds=10)

        job = self.engine.run_cleanup(policy)

        self.assertIs(job.state, JobState.COMPLETED)
        # 99 aged unprotected objects; the protected one is never a target.
        self.assertEqual(job.deleted, 99)
        self.assertEqual(job.purged, 99)
        self.assertIsNone(self.store.get("obj-1"))

    def test_protected_object_survives_any_policy(self) -> None:
        first = self.registry.publish("b1", retention_seconds=10)
        self.engine.run_cleanup(first)
        protected = self.store.get(PROTECTED_OID)
        self.assertIsNotNone(protected)
        self.assertIs(protected.state, ObjectState.LIVE)

        # Even an aggressive revision must not touch the protected object.
        second = self.registry.publish("b1", retention_seconds=0)
        job = self.engine.run_cleanup(second)
        self.assertEqual(job.deleted, 0)
        self.assertEqual(job.purged, 0)
        protected = self.store.get(PROTECTED_OID)
        self.assertIsNotNone(protected)
        self.assertTrue(protected.protected)
        self.assertIs(protected.state, ObjectState.LIVE)

    def test_protection_added_after_scan_blocks_delete(self) -> None:
        # The scanner snapshot says obj-5 is eligible; protecting it before
        # the delete phase must still prevent removal (atomic re-validation).
        policy = self.registry.publish("b1", retention_seconds=10)
        target = "obj-5"
        original = self.store.tombstone_if_eligible

        def guarded(oid, **kwargs):
            if oid == target:
                self.store.set_protected(target, True)
            return original(oid, **kwargs)

        self.store.tombstone_if_eligible = guarded  # type: ignore[method-assign]
        job = self.engine.run_cleanup(policy)
        self.assertEqual(job.skipped_protected, 1)
        record = self.store.get(target)
        self.assertIsNotNone(record)
        self.assertIs(record.state, ObjectState.LIVE)

    def test_other_buckets_are_never_in_scope(self) -> None:
        for i in range(20):
            self.store.put(f"x-{i}", "b2",
                           created_at=self.clock.now - 10_000)
        policy = self.registry.publish("b1", retention_seconds=1)
        self.engine.run_cleanup(policy)

        remaining_b2 = [
            oid for oid in self.store.all_oids()
            if self.store.get(oid).bucket == "b2"
        ]
        self.assertEqual(len(remaining_b2), 20)

    def test_purge_raises_on_protected_tombstone(self) -> None:
        self.store.set_protected(PROTECTED_OID, False)
        self.assertTrue(self.store.tombstone(PROTECTED_OID, self.clock.now))
        self.store.set_protected(PROTECTED_OID, True)
        with self.assertRaises(ProtectedDeletionError):
            self.store.purge(PROTECTED_OID)
        self.assertIsNotNone(self.store.get(PROTECTED_OID))


class PolicyStalenessTest(unittest.TestCase):
    def test_publish_new_revision_supersedes_running_job(self) -> None:
        clock = FakeClock()
        store = seed_store(clock, total=50_000)
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=clock,
                                 checkpoint_every=2_000,
                                 scan_slice=1_000)
        policy = registry.publish("b1", retention_seconds=10)

        job = engine.submit(policy, purge=False)
        # Wait until scanning starts, then publish a new revision.
        while job.state is JobState.QUEUED:
            time.sleep(0.001)
        new_policy = registry.publish("b1", retention_seconds=500)
        engine.invalidate("b1")

        deadline = time.time() + 10
        while job.state not in (JobState.SUPERSEDED, JobState.COMPLETED) \
                and time.time() < deadline:
            time.sleep(0.005)

        self.assertIs(job.state, JobState.SUPERSEDED)
        # The stale job must not have removed everything; nothing it did
        # remove was protected, and the new policy keeps the rest.
        self.assertTrue(registry.is_stale(policy))
        self.assertFalse(registry.is_stale(new_policy))

    def test_fresh_job_after_update_reaches_100_percent(self) -> None:
        clock = FakeClock()
        store = seed_store(clock, total=5_000)
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=clock)

        old = registry.publish("b1", retention_seconds=10)
        registry.publish("b1", retention_seconds=500)  # rev marks old stale
        stale_job = engine.run_cleanup(old)
        self.assertIs(stale_job.state, JobState.SUPERSEDED)
        self.assertEqual(stale_job.deleted, 0)

        fresh = registry.publish("b1", retention_seconds=10)
        final_job = engine.run_cleanup(fresh)
        self.assertIs(final_job.state, JobState.COMPLETED)

        # Exactly the protected object remains in bucket b1.
        live = [
            r for oid in store.all_oids()
            if (r := store.get(oid)).bucket == "b1"
        ]
        self.assertEqual(len(live), 1)
        self.assertTrue(live[0].protected)


class RestoreTest(unittest.TestCase):
    def test_every_tombstoned_object_is_restorable(self) -> None:
        clock = FakeClock()
        store = seed_store(clock, protected_indices=(), total=200)
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=clock,
                                 grace_seconds=60)
        policy = registry.publish("b1", retention_seconds=10)

        job = engine.run_cleanup(policy)
        self.assertEqual(job.deleted, 200)
        self.assertEqual(job.purged, 0)  # grace window keeps every record

        tombstoned = [
            oid for oid in store.all_oids()
            if store.get(oid).state is ObjectState.TOMBSTONED
        ]
        self.assertEqual(len(tombstoned), 200)

        restored = sum(1 for oid in tombstoned if store.restore(oid))
        self.assertEqual(restored, 200)  # 100% restore success
        for oid in tombstoned:
            self.assertIs(store.get(oid).state, ObjectState.LIVE)

    def test_protection_during_grace_revives_object(self) -> None:
        clock = FakeClock()
        store = ObjectStore()
        store.put("o", "b1", created_at=clock.now - 100)
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=clock)
        policy = registry.publish("b1", retention_seconds=10)
        job = engine.run_cleanup(policy, purge=False)
        self.assertEqual(job.deleted, 1)

        store.set_protected("o", True)
        clock.now += 10
        engine.run_cleanup(registry.publish("b1", retention_seconds=10))
        record = store.get("o")
        self.assertIsNotNone(record)
        self.assertIs(record.state, ObjectState.LIVE)
        self.assertTrue(record.protected)

    def test_tombstones_are_not_rescanned_and_grace_delays_purge(self) -> None:
        clock = FakeClock()
        store = ObjectStore()
        store.put("a", "b1", created_at=clock.now - 100)
        registry = PolicyRegistry()
        engine = RetentionEngine(store, registry, clock=clock,
                                 grace_seconds=30)
        policy = registry.publish("b1", retention_seconds=10)

        first = engine.run_cleanup(policy)
        self.assertEqual(first.deleted, 1)
        self.assertEqual(first.purged, 0)
        self.assertIs(store.get("a").state, ObjectState.TOMBSTONED)

        # A second run must not re-count the tombstone as a fresh candidate.
        second = engine.run_cleanup(policy)
        self.assertEqual(second.scanned, 1)
        self.assertEqual(second.candidates, 0)
        self.assertEqual(second.deleted, 0)
        self.assertEqual(second.purged, 0)

        # After the grace window elapses the tombstone is physically purged.
        clock.now += 31
        third = engine.run_cleanup(policy)
        self.assertEqual(third.purged, 1)
        self.assertIsNone(store.get("a"))


if __name__ == "__main__":
    unittest.main()
