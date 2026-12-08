import unittest

from keyrotation.crypto import KEK_KEY_SIZE
from keyrotation.errors import (
    IsolationViolation,
    KeyRevokedError,
    RotationStateError,
)
from keyrotation.keyring import KeyDirectory, KeyRing, KeyState


class KeyRingStateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.ring = KeyRing("tenant-a")
        self.ring.add_key(1)

    def test_first_key_is_active(self) -> None:
        self.assertEqual(self.ring.active_version, 1)
        self.assertIs(self.ring.state_of(1), KeyState.ACTIVE)

    def test_rotate_demotes_old_and_activates_new(self) -> None:
        old, new = self.ring.rotate(2)
        self.assertEqual((old, new), (1, 2))
        self.assertIs(self.ring.state_of(1), KeyState.DECRYPT_ONLY)
        self.assertIs(self.ring.state_of(2), KeyState.ACTIVE)
        self.assertEqual(self.ring.active_version, 2)

    def test_decrypt_only_key_cannot_write_but_can_decrypt(self) -> None:
        self.ring.rotate(2)
        with self.assertRaises(RotationStateError):
            self.ring.get("tenant-a", 1, for_writing=True)
        kek = self.ring.get("tenant-a", 1)
        self.assertEqual(kek.version, 1)

    def test_duplicate_version_rejected(self) -> None:
        with self.assertRaises(RotationStateError):
            self.ring.add_key(1)

    def test_revocation_zeroizes_material_and_blocks_decrypt(self) -> None:
        self.ring.rotate(2)
        self.ring.revoke_version(1)
        self.assertIs(self.ring.state_of(1), KeyState.REVOKED)
        self.assertTrue(self.ring.material_is_zeroized(1))
        with self.assertRaises(KeyRevokedError):
            self.ring.get("tenant-a", 1)

    def test_active_key_cannot_be_revoked(self) -> None:
        with self.assertRaises(RotationStateError):
            self.ring.revoke_version(1)


class DirectoryIsolationTest(unittest.TestCase):
    def test_rings_are_tenant_scoped(self) -> None:
        directory = KeyDirectory()
        ring_a = directory.provision("tenant-a")
        ring_b = directory.provision("tenant-b")
        self.assertIsNot(ring_a, ring_b)
        self.assertEqual(directory.tenants(), ["tenant-a", "tenant-b"])

    def test_ring_rejects_foreign_tenant_context(self) -> None:
        directory = KeyDirectory()
        directory.provision("tenant-a")
        with self.assertRaises(IsolationViolation):
            directory.ring("tenant-a").get("tenant-b", 1)

    def test_keys_of_equal_version_remain_distinct_material(self) -> None:
        directory = KeyDirectory()
        ring_a = directory.provision("tenant-a")
        ring_b = directory.provision("tenant-b")
        self.assertNotEqual(
            ring_a.get("tenant-a", 1).material,
            ring_b.get("tenant-b", 1).material,
        )
        self.assertEqual(len(ring_a.get("tenant-a", 1).material), KEK_KEY_SIZE)

    def test_double_provision_rejected(self) -> None:
        directory = KeyDirectory()
        directory.provision("tenant-a")
        with self.assertRaises(RotationStateError):
            directory.provision("tenant-a")


if __name__ == "__main__":
    unittest.main()
