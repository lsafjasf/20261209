import unittest

from keyrotation.errors import IsolationViolation, UnknownKeyError
from keyrotation.keyring import KeyDirectory, KeyState
from keyrotation.rotation import RotationManager
from keyrotation.storage import ObjectStore
from keyrotation.throttle import SimClock


class TenantIsolationEndToEndTest(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = KeyDirectory()
        self.directory.provision("acme")
        self.directory.provision("globex")
        self.store = ObjectStore()
        self.manager = RotationManager(
            self.directory, self.store, clock=SimClock()
        )
        self.manager.write("acme", "ledger", b"acme-secret")
        self.manager.write("globex", "ledger", b"globex-secret")

    def test_each_tenant_reads_only_its_own_plaintext(self) -> None:
        self.assertEqual(self.manager.read("acme", "ledger"), b"acme-secret")
        self.assertEqual(self.manager.read("globex", "ledger"), b"globex-secret")

    def test_cross_tenant_decryption_is_blocked(self) -> None:
        self.assertFalse(
            self.manager.verify_isolation("acme", "globex", "ledger")
        )

    def test_rotating_one_tenant_does_not_touch_the_other(self) -> None:
        acme_job = self.manager.rotate_tenant(
            "acme", max_rate_bytes_per_sec=10_000
        )
        self.assertEqual(
            self.directory.ring("globex").active_version, 1
        )
        self.assertEqual(
            self.directory.ring("acme").active_version, acme_job.new_version
        )
        self.assertEqual(self.manager.read("globex", "ledger"), b"globex-secret")
        self.assertEqual(self.manager.read("acme", "ledger"), b"acme-secret")

    def test_revoked_acme_key_cannot_open_blob_via_globex_ring(self) -> None:
        job = self.manager.rotate_tenant("acme", max_rate_bytes_per_sec=10_000)
        acme_blob = self.store.get("acme", "ledger").blob
        object.__setattr__(acme_blob, "kek_version", job.old_version)
        # globex happens to have the same version number, but its distinct KEK
        # material and the AAD tenant binding make decryption impossible.
        self.assertFalse(
            self.manager.verify_isolation("acme", "globex", "ledger")
        )
        globex_ring = self.directory.ring("globex")
        with self.assertRaises((UnknownKeyError, IsolationViolation)):
            globex_ring.get("acme", job.old_version)

    def test_both_tenants_can_rotate_independently_to_same_version_numbers(self) -> None:
        acme_job = self.manager.rotate_tenant(
            "acme", max_rate_bytes_per_sec=10_000
        )
        globex_job = self.manager.rotate_tenant(
            "globex", max_rate_bytes_per_sec=10_000
        )
        self.assertEqual(acme_job.new_version, globex_job.new_version)
        for tenant, payload in (("acme", b"acme-secret"), ("globex", b"globex-secret")):
            self.assertEqual(self.manager.read(tenant, "ledger"), payload)
            ring = self.directory.ring(tenant)
            self.assertIs(ring.state_of(1), KeyState.REVOKED)
            self.assertTrue(ring.material_is_zeroized(1))


if __name__ == "__main__":
    unittest.main()
