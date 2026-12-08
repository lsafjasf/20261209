"""Durable state store with atomic writes, checksums and a backup copy.

Guarantees:
- A crash mid-write never corrupts the last good state (tmp + fsync + rename).
- Every payload carries a SHA-256 checksum; corrupt files are never adopted.
- The previous good state is kept as ``backup.json`` before any replace.
- A handover file is only cleared after the new instance acknowledges it,
  so a failed takeover never destroys the scene.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile


class StateError(Exception):
    """Raised when no usable state exists in the store."""


def _envelope(seq: int, payload: dict) -> dict:
    body = json.dumps({"seq": seq, "payload": payload}, sort_keys=True).encode()
    return {
        "seq": seq,
        "payload": payload,
        "checksum": hashlib.sha256(body).hexdigest(),
    }


def _verify(data: dict) -> tuple[int, dict]:
    if not isinstance(data, dict) or "seq" not in data or "payload" not in data:
        raise StateError("malformed state envelope")
    body = json.dumps(
        {"seq": data["seq"], "payload": data["payload"]}, sort_keys=True
    ).encode()
    if hashlib.sha256(body).hexdigest() != data.get("checksum"):
        raise StateError("state checksum mismatch")
    return int(data["seq"]), data["payload"]


class StateStore:
    CURRENT = "current.json"
    BACKUP = "backup.json"
    HANDOVER = "handover.json"

    def __init__(self, directory: str):
        self.dir = directory
        os.makedirs(self.dir, exist_ok=True)

    def _path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    def _atomic_write(self, name: str, data: dict) -> None:
        fd, tmp = tempfile.mkstemp(dir=self.dir, prefix=".tmp-")
        try:
            with os.fdopen(fd, "w") as fh:
                json.dump(data, fh)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, self._path(name))
            dirfd = os.open(self.dir, os.O_DIRECTORY)
            try:
                os.fsync(dirfd)
            finally:
                os.close(dirfd)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def _read(self, name: str) -> tuple[int, dict]:
        with open(self._path(name), "r") as fh:
            return _verify(json.load(fh))

    def save(self, seq: int, payload: dict) -> None:
        """Persist state; the previous current state becomes the backup."""
        if os.path.exists(self._path(self.CURRENT)):
            try:
                seq_old, old = self._read(self.CURRENT)
                self._atomic_write(self.BACKUP, _envelope(seq_old, old))
            except (StateError, OSError, ValueError):
                pass  # never let a bad current file block a good save
        self._atomic_write(self.CURRENT, _envelope(seq, payload))

    def save_handover(self, seq: int, payload: dict) -> None:
        """Write the handover snapshot the next instance should adopt."""
        self._atomic_write(self.HANDOVER, _envelope(seq, payload))

    def load(self) -> tuple[int, dict, str]:
        """Load the best available state: handover, then current, then backup.

        Corrupt candidates are skipped, never deleted, so the scene is
        preserved for manual inspection.
        """
        errors = []
        for name in (self.HANDOVER, self.CURRENT, self.BACKUP):
            if not os.path.exists(self._path(name)):
                continue
            try:
                seq, payload = self._read(name)
                return seq, payload, name
            except (StateError, OSError, ValueError) as exc:
                errors.append(f"{name}: {exc}")
        if errors:
            raise StateError("no usable state (" + "; ".join(errors) + ")")
        raise StateError("no state found")

    def commit_handover(self) -> None:
        """Promote an acknowledged handover to current, then clear it.

        Only call this after the new instance has confirmed adoption.
        """
        if not os.path.exists(self._path(self.HANDOVER)):
            return
        seq, payload = self._read(self.HANDOVER)
        self.save(seq, payload)
        os.unlink(self._path(self.HANDOVER))

    def has_handover(self) -> bool:
        return os.path.exists(self._path(self.HANDOVER))
