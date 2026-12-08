"""Canonical version manifests.

Manifests are compressed because they are rollback metadata, not payload data.
They list every directory, file and symlink so an evicted version can be
reconstructed from the content-addressed blob store without copying payloads.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from typing import Any


def blob_key(digest: str, mode: int) -> str:
    return f"sha256-{digest}-{mode:04o}"


def digest_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def hash_file(
    path: str, chunk_size: int = 1024 * 1024
) -> tuple[str, int]:
    """Return ``(sha256_hex, size)`` while reading *path* once."""
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def canonical(entries: list[list[Any]]) -> bytes:
    return json.dumps(
        entries, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")


def compute_tree_digest(entries: list[list[Any]]) -> str:
    return digest_bytes(canonical(entries))


def encode_manifest(manifest: dict[str, Any]) -> bytes:
    raw = json.dumps(
        manifest, separators=(",", ":"), sort_keys=True, ensure_ascii=True
    ).encode("ascii")
    return gzip.compress(raw, compresslevel=6, mtime=0)


def decode_manifest(data: bytes) -> dict[str, Any]:
    return json.loads(gzip.decompress(data))


def referenced_blobs(entries: list[list[Any]]) -> set[str]:
    return {entry[2] for entry in entries if entry[0] == "f"}
