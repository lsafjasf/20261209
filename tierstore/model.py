"""Immutable object references and persisted per-key metadata."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


VALID_TIERS = ("hot", "cold")


def key_token(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:40]


@dataclass(frozen=True)
class ObjectRef:
    tier: str
    path: str
    file_id: str
    version: int
    size: int
    sha256: str

    def with_tier(self, tier: str, path: str) -> "ObjectRef":
        return replace(self, tier=tier, path=path)


@dataclass(frozen=True)
class Record:
    key: str
    ref: ObjectRef

    def to_json_bytes(self) -> bytes:
        payload = {
            "key": self.key,
            "version": self.ref.version,
            "tier": self.ref.tier,
            "path": self.ref.path,
            "file_id": self.ref.file_id,
            "size": self.ref.size,
            "sha256": self.ref.sha256,
        }
        return json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> "Record":
        data = json.loads(raw.decode("utf-8"))
        ref = ObjectRef(
            tier=str(data["tier"]),
            path=str(data["path"]),
            file_id=str(data["file_id"]),
            version=int(data["version"]),
            size=int(data["size"]),
            sha256=str(data["sha256"]),
        )
        if ref.tier not in VALID_TIERS:
            raise ValueError(f"unknown tier in metadata: {ref.tier}")
        return cls(key=str(data["key"]), ref=ref)


def safe_relative_path(root: Path, relative: str) -> Path:
    candidate = (root / relative).resolve()
    root_resolved = root.resolve()
    try:
        candidate.relative_to(root_resolved)
    except ValueError as exc:
        raise ValueError(f"metadata path escapes store root: {relative}") from exc
    return candidate


def file_id_for(version: int) -> str:
    return f"v{version:08d}-{os.urandom(8).hex()}"

