import unittest

from cryptography.exceptions import InvalidTag

from keyrotation.errors import IsolationViolation
from keyrotation.crypto import (
    KEK,
    SealedBlob,
    data_aad,
    open_object,
    seal_object,
)


class CryptoRoundTripTest(unittest.TestCase):
    def setUp(self) -> None:
        self.kek = KEK("tenant-a", 1, b"k" * 32)

    def test_seal_and_open_roundtrip(self) -> None:
        plaintext = b"payroll-export-2026"
        blob = seal_object(self.kek, "tenant-a", "obj-1", plaintext)
        self.assertEqual(blob.kek_version, 1)
        self.assertEqual(
            open_object(self.kek, "tenant-a", "obj-1", blob), plaintext
        )

    def test_each_object_gets_a_fresh_dek(self) -> None:
        first = seal_object(self.kek, "tenant-a", "obj-1", b"same")
        second = seal_object(self.kek, "tenant-a", "obj-2", b"same")
        self.assertNotEqual(first.wrapped_dek, second.wrapped_dek)
        self.assertNotEqual(first.data_nonce, second.data_nonce)

    def test_tampered_ciphertext_is_rejected(self) -> None:
        blob = seal_object(self.kek, "tenant-a", "obj-1", b"secret")
        tampered = SealedBlob(
            blob.kek_version,
            blob.wrap_nonce,
            blob.wrapped_dek,
            blob.data_nonce,
            blob.ciphertext[:-1] + bytes([blob.ciphertext[-1] ^ 0xFF]),
        )
        with self.assertRaises(InvalidTag):
            open_object(self.kek, "tenant-a", "obj-1", tampered)

    def test_object_id_swap_is_rejected(self) -> None:
        blob = seal_object(self.kek, "tenant-a", "obj-1", b"secret")
        with self.assertRaises(InvalidTag):
            open_object(self.kek, "tenant-a", "obj-2", blob)

    def test_blob_serialization_is_stable(self) -> None:
        blob = seal_object(self.kek, "tenant-a", "obj-1", b"secret")
        restored = SealedBlob.from_bytes(blob.to_bytes())
        self.assertEqual(restored, blob)
        self.assertEqual(
            open_object(self.kek, "tenant-a", "obj-1", restored), b"secret"
        )


class IsolationTest(unittest.TestCase):
    def test_tenant_swap_fails_aad_authentication(self) -> None:
        kek_a = KEK("tenant-a", 1, b"a" * 32)
        blob = seal_object(kek_a, "tenant-a", "obj-1", b"secret")
        with self.assertRaises((InvalidTag, IsolationViolation)):
            open_object(kek_a, "tenant-b", "obj-1", blob)

    def test_unwrap_with_foreign_tenant_context_rejected(self) -> None:
        kek_a = KEK("tenant-a", 1, b"a" * 32)
        nonce, wrapped = kek_a.wrap(b"d" * 32)
        with self.assertRaises(IsolationViolation):
            kek_a.unwrap(wrapped, nonce, "tenant-b", 1)

    def test_unwrap_with_foreign_version_rejected(self) -> None:
        kek_a = KEK("tenant-a", 1, b"a" * 32)
        nonce, wrapped = kek_a.wrap(b"d" * 32)
        with self.assertRaises(IsolationViolation):
            kek_a.unwrap(wrapped, nonce, "tenant-a", 2)

    def test_aad_frames_are_ambiguity_free(self) -> None:
        aad_ab = data_aad("ab", "c", 1)
        aad_a_bc = data_aad("a", "bc", 1)
        self.assertNotEqual(aad_ab, aad_a_bc)


if __name__ == "__main__":
    unittest.main()
