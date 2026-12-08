"""Envelope-encryption primitives.

Every object is encrypted with a fresh 256-bit data encryption key (DEK).
The DEK is wrapped by a tenant-specific key encryption key (KEK) version.
A sealed blob therefore only exposes ciphertext to storage; the raw DEK never
persists and KEK bytes never leave the key directory.

All AES-GCM operations bind authenticated additional data (AAD) that pins the
blob to a tenant id, object id and key version.  Swapping a blob between
tenants or objects, or wrapping it under a foreign key, fails authentication
instead of silently decrypting.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

KEK_KEY_SIZE = 32
DEK_KEY_SIZE = 32
NONCE_SIZE = 12
KEY_VERSION_SIZE = 4


def _frame(*parts: bytes) -> bytes:
    """Length-prefix each part so the AAD/frame cannot be ambiguously parsed."""
    chunks = [struct.pack(">I", len(part)) for part in parts]
    return b"".join(chunks) + b"".join(parts)


def data_aad(tenant_id: str, object_id: str, kek_version: int) -> bytes:
    return _frame(
        b"object-v1",
        tenant_id.encode("utf-8"),
        object_id.encode("utf-8"),
        struct.pack(">I", kek_version),
    )


def wrap_aad(tenant_id: str, kek_version: int) -> bytes:
    return _frame(
        b"wrap-v1",
        tenant_id.encode("utf-8"),
        struct.pack(">I", kek_version),
    )


def generate_dek() -> bytes:
    return os.urandom(DEK_KEY_SIZE)


def _gcm_encrypt(key: bytes, plaintext: bytes, aad: bytes) -> tuple[bytes, bytes]:
    nonce = os.urandom(NONCE_SIZE)
    ciphertext = AESGCM(key).encrypt(nonce, plaintext, aad)
    return nonce, ciphertext


def _gcm_decrypt(key: bytes, nonce: bytes, ciphertext: bytes, aad: bytes) -> bytes:
    return AESGCM(key).decrypt(nonce, ciphertext, aad)


@dataclass(frozen=True)
class KEK:
    """A versioned key-encryption key owned by exactly one tenant."""

    tenant_id: str
    version: int
    material: bytes

    def wrap(self, dek: bytes) -> tuple[bytes, bytes]:
        return _gcm_encrypt(self.material, dek, wrap_aad(self.tenant_id, self.version))

    def unwrap(self, wrapped_dek: bytes, wrap_nonce: bytes, tenant_id: str, version: int) -> bytes:
        if tenant_id != self.tenant_id or version != self.version:
            from .errors import IsolationViolation

            raise IsolationViolation(
                f"KEK v{self.version} of tenant {self.tenant_id!r} cannot unwrap "
                f"a blob addressed to tenant {tenant_id!r} v{version}"
            )
        return _gcm_decrypt(
            self.material, wrap_nonce, wrapped_dek, wrap_aad(tenant_id, version)
        )


@dataclass(frozen=True)
class SealedBlob:
    """Wire representation persisted by the object store."""

    kek_version: int
    wrap_nonce: bytes
    wrapped_dek: bytes
    data_nonce: bytes
    ciphertext: bytes

    def to_bytes(self) -> bytes:
        return b"KRB1" + b"".join(
            struct.pack(">I", len(part)) + part
            for part in (
                struct.pack(">I", self.kek_version),
                self.wrap_nonce,
                self.wrapped_dek,
                self.data_nonce,
                self.ciphertext,
            )
        )

    @classmethod
    def from_bytes(cls, raw: bytes) -> "SealedBlob":
        if raw[:4] != b"KRB1":
            raise ValueError("bad blob magic")
        offset = 4
        parts = []
        for _ in range(5):
            (length,) = struct.unpack(">I", raw[offset : offset + 4])
            offset += 4
            parts.append(raw[offset : offset + length])
            offset += length
        (kek_version,) = struct.unpack(">I", parts[0])
        return cls(kek_version, parts[1], parts[2], parts[3], parts[4])


def seal_object(kek: KEK, tenant_id: str, object_id: str, plaintext: bytes) -> SealedBlob:
    """Encrypt one object with a fresh DEK wrapped by ``kek``."""
    dek = generate_dek()
    data_nonce, ciphertext = _gcm_encrypt(
        dek, plaintext, data_aad(tenant_id, object_id, kek.version)
    )
    wrap_nonce, wrapped_dek = kek.wrap(dek)
    return SealedBlob(kek.version, wrap_nonce, wrapped_dek, data_nonce, ciphertext)


def open_object(
    kek: KEK, tenant_id: str, object_id: str, blob: SealedBlob
) -> bytes:
    """Decrypt a blob, enforcing the tenant/object/version binding in the AAD."""
    dek = kek.unwrap(blob.wrapped_dek, blob.wrap_nonce, tenant_id, blob.kek_version)
    return _gcm_decrypt(
        dek,
        blob.data_nonce,
        blob.ciphertext,
        data_aad(tenant_id, object_id, blob.kek_version),
    )
