"""Encrypted object storage.

The store only ever holds :class:`SealedBlob` bytes; it has no access to KEK
or DEK material.  Every access is qualified by tenant id and object id so a
foreign tenant cannot even reach another tenant's ciphertext.
"""

from __future__ import annotations

from dataclasses import dataclass

from .crypto import SealedBlob
from .errors import IsolationViolation, UnknownKeyError


@dataclass
class StoredObject:
    tenant_id: str
    object_id: str
    blob: SealedBlob
    size: int = 0

    @property
    def kek_version(self) -> int:
        return self.blob.kek_version


class ObjectStore:
    def __init__(self) -> None:
        self._objects: dict[tuple[str, str], StoredObject] = {}

    def _key(self, tenant_id: str, object_id: str) -> tuple[str, str]:
        return (tenant_id, object_id)

    def put(
        self,
        tenant_id: str,
        object_id: str,
        blob: SealedBlob,
        size: int = 0,
    ) -> None:
        self._objects[self._key(tenant_id, object_id)] = StoredObject(
            tenant_id, object_id, blob, size
        )

    def get(self, tenant_id: str, object_id: str) -> StoredObject:
        stored = self._objects.get(self._key(tenant_id, object_id))
        if stored is None:
            raise UnknownKeyError(
                f"object {object_id!r} not found for tenant {tenant_id!r}"
            )
        if stored.tenant_id != tenant_id:
            # Defensive: the composite key already prevents this in practice.
            raise IsolationViolation("object ownership check failed")
        return stored

    def delete(self, tenant_id: str, object_id: str) -> None:
        self._objects.pop(self._key(tenant_id, object_id), None)

    def list_objects(self, tenant_id: str) -> list[StoredObject]:
        return [
            stored
            for stored in self._objects.values()
            if stored.tenant_id == tenant_id
        ]

    def objects_with_key(self, tenant_id: str, kek_version: int) -> list[StoredObject]:
        """Residual scan: objects still sealed under a given key version."""
        return [
            stored
            for stored in self.list_objects(tenant_id)
            if stored.kek_version == kek_version
        ]

    def count(self, tenant_id: str | None = None) -> int:
        if tenant_id is None:
            return len(self._objects)
        return len(self.list_objects(tenant_id))
