"""Atomic materialized-state checkpoints.

A checkpoint is the full ``MergeState.export`` view. It is written to a temp
file, fsynced, then atomically renamed over the previous one, so a crash always
leaves either the old or the new complete checkpoint - never a torn file.

Invariant pairing with the event log:
  * The checkpoint is published (renamed) BEFORE the engine empties the log.
    A crash between the two steps simply makes recovery replay the surviving
    frames, which the rebuilt ``seen`` set rejects as duplicates.
  * The document is self-contained: it holds the complete seen-id set and the
    full materialized table, so no frame-offset arithmetic is needed.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


class CheckpointStore:
    def __init__(self, path: str | os.PathLike) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def exists(self) -> bool:
        return self._path.exists()

    def save(self, view: dict[str, Any]) -> None:
        document = {"version": 1, "state": view}
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(document, fh, separators=(",", ":"), ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._path)
        parent_fd = os.open(self._path.parent, os.O_RDONLY)
        try:
            os.fsync(parent_fd)
        finally:
            os.close(parent_fd)

    def load(self) -> tuple[dict[str, Any], int]:
        if not self._path.exists():
            return ({"seen": [], "tables": {}}, 0)
        with open(self._path, "r", encoding="utf-8") as fh:
            document = json.load(fh)
        return document["state"], 0

    def size_bytes(self) -> int:
        return self._path.stat().st_size if self._path.exists() else 0
