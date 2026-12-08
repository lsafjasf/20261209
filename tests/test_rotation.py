import unittest

from keyrotation.errors import (
    KeyRevokedError,
    ResidualObjectsError,
    RotationStateError,
)
from keyrotation.keyring import KeyDirectory, KeyState
from keyrotation.rotation import RotationManager, RotationPhase
from keyrotation.storage import ObjectStore
from keyrotation.throttle import SimClock


class RotationFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = KeyDirectory()
        self.directory.provision("tenant-a")
        self.store = ObjectStore()
        self.clock = SimClock()
        self.manager = RotationManager(self.directory, self.store, clock=self.clock)
        for index in range(20):
            self.manager.write(
                "tenant-a", f"obj-{index:02d}", f"payload-{index}".encode()
            )

    def start(self, rate: int = 10_000):
        return self.manager.start_rotation(
            "tenant-a", max_rate_bytes_per_sec=rate
        )


class OnlineAvailabilityTest(RotationFixture):
    def test_new_writes_during_rotation_use_new_key_and_are_readable(self) -> None:
        job = self.start()
        for index in range(5):
            self.manager.write("tenant-a", f"new-{index}", b"fresh")
        for index in range(5):
            self.assertEqual(self.manager.read("tenant-a", f"new-{index}"), b"fresh")
            self.assertEqual(
                self.store.get("tenant-a", f"new-{index}").kek_version,
                job.new_version,
            )

    def test_old_objects_remain_readable_throughout_rotation(self) -> None:
        job = self.start()
        for index in range(20):
            self.assertEqual(
                self.manager.read(
                    "tenant-a", f"obj-{index:02d}", lazy_migrate=False
                ),
                f"payload-{index}".encode(),
            )
        self.manager.migrate_all(job)
        for index in range(20):
            self.assertEqual(
                self.manager.read("tenant-a", f"obj-{index:02d}"),
                f"payload-{index}".encode(),
            )

    def test_old_key_is_decrypt_only_not_revoked_during_rotation(self) -> None:
        job = self.start()
        self.assertIs(
            self.directory.ring("tenant-a").state_of(job.old_version),
            KeyState.DECRYPT_ONLY,
        )


class MigrationAndResidualTest(RotationFixture):
    def test_full_migration_leaves_zero_residuals(self) -> None:
        job = self.start()
        self.manager.migrate_all(job)
        self.assertEqual(len(self.manager.residuals(job)), 0)
        self.assertEqual(job.migrated_objects, 20)
        for stored in self.store.list_objects("tenant-a"):
            self.assertEqual(stored.kek_version, job.new_version)

    def test_finalize_blocks_revocation_while_residuals_exist(self) -> None:
        job = self.start()
        for _ in range(15):
            self.manager.migrate_next(job)
        with self.assertRaises(ResidualObjectsError):
            self.manager.finalize(job)
        self.assertIs(
            self.directory.ring("tenant-a").state_of(job.old_version),
            KeyState.DECRYPT_ONLY,
        )

    def test_finalize_revokes_and_zeroizes_old_key_after_clean_scan(self) -> None:
        job = self.start()
        self.manager.migrate_all(job)
        self.manager.finalize(job)
        ring = self.directory.ring("tenant-a")
        self.assertIs(ring.state_of(job.old_version), KeyState.REVOKED)
        self.assertTrue(ring.material_is_zeroized(job.old_version))
        self.assertIs(job.phase, RotationPhase.COMPLETED)

    def test_revoked_key_cannot_decrypt_any_blob(self) -> None:
        job = self.start()
        self.manager.migrate_all(job)
        self.manager.finalize(job)
        # A forged blob referencing the revoked version must be refused.
        self.manager.write("tenant-a", "forged", b"x")
        forged = self.store.get("tenant-a", "forged")
        object.__setattr__(forged.blob, "kek_version", job.old_version)
        self.store.put("tenant-a", "forged", forged.blob, size=forged.size)
        with self.assertRaises(KeyRevokedError):
            self.manager.read("tenant-a", "forged", lazy_migrate=False)

    def test_migration_is_resumable_after_interruption(self) -> None:
        job = self.start()
        for _ in range(7):
            self.manager.migrate_next(job)
        self.assertEqual(job.migrated_objects, 7)
        # Simulate a worker restart: a new manager over the same durable state.
        resumed_manager = RotationManager(
            self.directory, self.store, clock=self.clock
        )
        # The job bookkeeping is what a checkpoint store would hand back.
        resumed_manager._jobs["tenant-a"] = job
        resumed_manager.migrate_all(job)
        self.assertEqual(job.migrated_objects, 20)
        self.assertEqual(len(resumed_manager.residuals(job)), 0)

    def test_lazy_read_migrates_old_object_as_safety_net(self) -> None:
        job = self.start()
        self.manager.read("tenant-a", "obj-00")
        self.assertEqual(job.lazy_objects, 1)
        self.assertEqual(
            self.store.get("tenant-a", "obj-00").kek_version, job.new_version
        )
        # Background migration skips objects already moved lazily.
        self.manager.migrate_all(job)
        self.assertEqual(job.migrated_objects, 20)
        self.assertEqual(len(self.manager.residuals(job)), 0)

    def test_cannot_start_two_concurrent_rotations(self) -> None:
        self.start()
        with self.assertRaises(RotationStateError):
            self.start()

    def test_one_shot_rotate_tenant_path(self) -> None:
        job = self.manager.rotate_tenant(
            "tenant-a", max_rate_bytes_per_sec=10_000
        )
        self.assertIs(job.phase, RotationPhase.COMPLETED)
        self.assertEqual(
            self.manager.read("tenant-a", "obj-00"), b"payload-0"
        )


if __name__ == "__main__":
    unittest.main()
