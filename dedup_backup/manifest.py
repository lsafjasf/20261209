"""Atomic persistence and manifest helpers."""

from __future__ import annotations

import json
import os
import re
import tempfile
import uuid
from pathlib import Path
from typing import Any

from .errors import BackupNotFoundError, IntegrityError

MANIFEST_FORMAT = "dedup-backup-manifest/v1"
_BACKUP_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")


def new_backup_id() -> str:
    return uuid.uuid4().hex


def validate_backup_id(backup_id: str) -> str:
    if not isinstance(backup_id, str) or not _BACKUP_ID_RE.fullmatch(backup_id):
        raise ValueError("backup_id must be 1-128 safe characters")
    if backup_id in {".", ".."} or "/" in backup_id or "\\" in backup_id:
        raise ValueError("invalid backup_id")
    return backup_id


def fsync_directory(path: str | Path) -> None:
    """Persist directory entry changes where the platform supports it."""
    directory = Path(path)
    try:
        fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | Path, data: bytes, *, fsync: bool = True) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            if fsync:
                os.fsync(handle.fileno())
        os.replace(temporary, destination)
        if fsync:
            fsync_directory(destination.parent)
    except BaseException:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
        raise


def atomic_write_json(path: str | Path, payload: dict[str, Any]) -> None:
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    atomic_write_bytes(path, encoded.encode("utf-8"))


def read_json(path: str | Path) -> dict[str, Any]:
    try:
        raw = Path(path).read_bytes()
    except FileNotFoundError as exc:
        raise BackupNotFoundError(str(path)) from exc
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IntegrityError(f"corrupt metadata: {path}") from exc
    if not isinstance(payload, dict):
        raise IntegrityError(f"manifest is not an object: {path}")
    return payload


def manifest_path(root: str | Path, backup_id: str) -> Path:
    validate_backup_id(backup_id)
    return Path(root) / "manifests" / f"{backup_id}.json"


def load_manifest(root: str | Path, backup_id: str) -> dict[str, Any]:
    path = manifest_path(root, backup_id)
    manifest = read_json(path)
    if manifest.get("format") != MANIFEST_FORMAT:
        raise IntegrityError(f"unsupported manifest format: {path}")
    if manifest.get("backup_id") != backup_id:
        raise IntegrityError(
            f"manifest id mismatch: expected {backup_id}, got {manifest.get('backup_id')}"
        )
    return manifest


def canonical_manifest_bytes(manifest: dict[str, Any]) -> bytes:
    return json.dumps(
        manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
