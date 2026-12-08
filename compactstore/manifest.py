"""Manifest: the single source of truth for durable on-disk state.

The manifest lists every SSTable that belongs to the engine and its
level.  It is rewritten atomically (tmp file + fsync + rename + dir
fsync), so a crash sees either the old complete manifest or the new
complete one — never a half-written mix.

Crash invariant: an SSTable is part of the engine iff it is named in
the manifest.  Files left over from a crash (``.tmp`` outputs or tables
that never made it into a committed manifest) are orphans and are
unlinked on open.  Deleted tables are removed from disk only after the
manifest that drops them is durable, so they can never come back.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass


@dataclass(frozen=True, slots=True)
class TableSpec:
    id: int
    level: int

    @property
    def filename(self) -> str:
        return f"{self.id:010d}.sst"


def manifest_path(root: str) -> str:
    return os.path.join(root, "manifest.json")


def _tmp_path(root: str) -> str:
    return os.path.join(root, "manifest.json.tmp")


def write_manifest(
    root: str, levels: list[list[TableSpec]], next_file_id: int
) -> None:
    payload = {
        "version": 1,
        "next_file_id": next_file_id,
        "levels": [
            [asdict(spec) for spec in sorted(level, key=lambda s: s.id)]
            for level in levels
        ],
    }
    path = manifest_path(root)
    fd = os.open(_tmp_path(root), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, json.dumps(payload, separators=(",", ":")).encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    os.rename(_tmp_path(root), path)
    fd = os.open(root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_manifest(root: str) -> tuple[list[list[TableSpec]], int]:
    """Return (levels, next_file_id); an absent manifest means empty."""
    try:
        with open(manifest_path(root), "rb") as handle:
            payload = json.loads(handle.read())
    except FileNotFoundError:
        return [], 1
    levels = [
        [TableSpec(id=item["id"], level=item["level"]) for item in level]
        for level in payload["levels"]
    ]
    return levels, int(payload["next_file_id"])


def cleanup_orphans(root: str, live_files: set[str]) -> None:
    """Remove .tmp files and SSTables not named in the manifest."""
    for name in os.listdir(root):
        if name.endswith(".tmp"):
            _unlink(os.path.join(root, name))
        elif name.endswith(".sst") and name not in live_files:
            _unlink(os.path.join(root, name))


def _unlink(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
