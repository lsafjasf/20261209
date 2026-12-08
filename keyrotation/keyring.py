"""Tenant-scoped key rings with explicit key states and zeroization.

Key states::

    ACTIVE         newest version; used for every new write and for decryption
    DECRYPT_ONLY   previous versions; may decrypt/migrate existing blobs but
                   must never serve new writes
    REVOKED        rotation finished; material is zeroized and decryption fails

Each :class:`KeyRing` belongs to exactly one tenant.  The :class:`KeyDirectory`
never shares KEK material across tenants, which together with the AAD binding
in :mod:`keyrotation.crypto` makes the isolation boundary non-negotiable.
"""

from __future__ import annotations

import enum
import os
from dataclasses import dataclass, field

from .crypto import KEK, KEK_KEY_SIZE
from .errors import IsolationViolation, KeyRevokedError, RotationStateError, UnknownKeyError


class KeyState(enum.Enum):
    ACTIVE = "active"
    DECRYPT_ONLY = "decrypt_only"
    REVOKED = "revoked"


def _zeroize(material: bytearray) -> None:
    for index in range(len(material)):
        material[index] = 0


@dataclass
class ManagedKey:
    """A KEK plus its mutable lifecycle state."""

    kek: KEK
    state: KeyState = KeyState.ACTIVE

    @property
    def version(self) -> int:
        return self.kek.version

    def revoke(self) -> None:
        self.state = KeyState.REVOKED
        # The KEK is frozen, so move its bytes into a mutable view first.
        buffer = bytearray(self.kek.material)
        _zeroize(buffer)
        object.__setattr__(self.kek, "material", bytes(buffer))


@dataclass
class KeyRing:
    """Versioned key set for a single tenant."""

    tenant_id: str
    _keys: dict[int, ManagedKey] = field(default_factory=dict)
    _active_version: int | None = None

    def _check_tenant(self, tenant_id: str) -> None:
        if tenant_id != self.tenant_id:
            raise IsolationViolation(
                f"key ring of tenant {self.tenant_id!r} cannot serve {tenant_id!r}"
            )

    def add_key(
        self,
        version: int,
        material: bytes | None = None,
        *,
        activate: bool = False,
    ) -> ManagedKey:
        if version in self._keys:
            raise RotationStateError(f"key v{version} already exists for {self.tenant_id!r}")
        material = material or os.urandom(KEK_KEY_SIZE)
        managed = ManagedKey(KEK(self.tenant_id, version, material))
        self._keys[version] = managed
        if self._active_version is None or activate:
            self._active_version = version
            managed.state = KeyState.ACTIVE
        else:
            managed.state = KeyState.DECRYPT_ONLY
        return managed

    @property
    def active_version(self) -> int:
        if self._active_version is None:
            raise UnknownKeyError(f"no active key for tenant {self.tenant_id!r}")
        return self._active_version

    def get(self, tenant_id: str, version: int, *, for_writing: bool = False) -> KEK:
        self._check_tenant(tenant_id)
        managed = self._keys.get(version)
        if managed is None:
            raise UnknownKeyError(
                f"unknown key v{version} for tenant {tenant_id!r}"
            )
        if managed.state is KeyState.REVOKED:
            raise KeyRevokedError(
                f"key v{version} of tenant {tenant_id!r} is revoked"
            )
        if for_writing and managed.state is not KeyState.ACTIVE:
            raise RotationStateError(
                f"key v{version} is {managed.state.value}; only the active key may write"
            )
        return managed.kek

    def active_kek(self, tenant_id: str) -> KEK:
        return self.get(tenant_id, self.active_version, for_writing=True)

    def rotate(self, new_version: int) -> tuple[int, int]:
        """Introduce ``new_version`` as active; demote the old active key.

        The old key enters DECRYPT_ONLY instead of being revoked, so every
        object sealed under it stays readable throughout the rotation.
        """
        if new_version in self._keys:
            raise RotationStateError(f"key v{new_version} already exists")
        old_version = self.active_version
        self._keys[old_version].state = KeyState.DECRYPT_ONLY
        self.add_key(new_version, activate=True)
        return old_version, new_version

    def revoke_version(self, version: int) -> None:
        managed = self._keys.get(version)
        if managed is None:
            raise UnknownKeyError(f"unknown key v{version}")
        if version == self._active_version:
            raise RotationStateError("the active key cannot be revoked")
        managed.revoke()

    def decrypt_only_versions(self) -> list[int]:
        return [
            version
            for version, managed in self._keys.items()
            if managed.state is KeyState.DECRYPT_ONLY
        ]

    def revoked_versions(self) -> list[int]:
        return [
            version
            for version, managed in self._keys.items()
            if managed.state is KeyState.REVOKED
        ]

    def state_of(self, version: int) -> KeyState:
        managed = self._keys.get(version)
        if managed is None:
            raise UnknownKeyError(f"unknown key v{version}")
        return managed.state

    def material_is_zeroized(self, version: int) -> bool:
        return self._keys[version].kek.material == b"\x00" * KEK_KEY_SIZE


class KeyDirectory:
    """Holds one isolated :class:`KeyRing` per tenant."""

    def __init__(self) -> None:
        self._rings: dict[str, KeyRing] = {}

    def provision(self, tenant_id: str, first_version: int = 1) -> KeyRing:
        if tenant_id in self._rings:
            raise RotationStateError(f"tenant {tenant_id!r} already provisioned")
        ring = KeyRing(tenant_id)
        ring.add_key(first_version)
        self._rings[tenant_id] = ring
        return ring

    def ring(self, tenant_id: str) -> KeyRing:
        ring = self._rings.get(tenant_id)
        if ring is None:
            raise UnknownKeyError(f"unknown tenant {tenant_id!r}")
        return ring

    def tenants(self) -> list[str]:
        return sorted(self._rings)
