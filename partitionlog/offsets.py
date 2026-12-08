"""Durable consumer-group offset storage.

Each consumer group owns one atomic JSON file under ``<log>/offsets/``.
Writes go through a temp file in the same directory, ``fsync`` and
``os.replace`` so a crash never leaves a partially written offset file.
Offsets are monotonically increasing record positions and may never be
committed beyond the end of the log.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from pathlib import Path

from .errors import OffsetOutOfRangeError, OffsetRegressionError

OFFSET_FORMAT = "partitionlog-offsets/1"


def _fsync_directory(directory: Path) -> None:
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        fd = os.open(directory, flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_json(path: Path, payload: dict) -> None:
    """Write JSON atomically via temp file + fsync + rename."""
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        _fsync_directory(path.parent)
    except BaseException:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


class OffsetStore:
    """Per-group committed offsets backed by atomic JSON files."""

    def __init__(self, directory: str | Path):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=True)
        self._locks: dict[str, threading.Lock] = {}
        self._registry_lock = threading.Lock()

    def _group_lock(self, group: str) -> threading.Lock:
        with self._registry_lock:
            lock = self._locks.get(group)
            if lock is None:
                lock = threading.Lock()
                self._locks[group] = lock
            return lock

    def path_for(self, group: str) -> Path:
        if not group or not isinstance(group, str):
            raise ValueError("consumer group must be a non-empty string")
        safe = group.replace("/", "_").replace(os.sep, "_")
        return self.directory / f"{safe}.json"

    def load(self, group: str) -> dict:
        path = self.path_for(group)
        if not path.exists():
            return {"format": OFFSET_FORMAT, "group": group, "offset": 0, "updated_at": None}
        with path.open("r", encoding="utf-8") as handle:
            data = json.load(handle)
        if data.get("format") != OFFSET_FORMAT:
            raise ValueError(f"unsupported offset file format in {path}")
        return data

    def get(self, group: str) -> int:
        return int(self.load(group).get("offset", 0))

    def commit(
        self,
        group: str,
        offset: int,
        *,
        log_size: int | None = None,
    ) -> int:
        """Persist ``offset`` for ``group``.

        ``offset`` is the number of records already consumed (the next
        record sequence is ``offset + 1``).
        """
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be a non-negative integer")
        if log_size is not None and offset > log_size:
            raise OffsetOutOfRangeError(
                f"offset {offset} is beyond log size {log_size} for group {group!r}"
            )
        lock = self._group_lock(group)
        with lock:
            current = self.get(group)
            if offset < current:
                raise OffsetRegressionError(
                    f"offset regression for group {group!r}: {offset} < committed {current}"
                )
            payload = {
                "format": OFFSET_FORMAT,
                "group": group,
                "offset": offset,
                "updated_at": time.time(),
            }
            atomic_write_json(self.path_for(group), payload)
            return offset

    def groups(self) -> list[str]:
        return sorted(path.stem for path in self.directory.glob("*.json"))

    def pending_temp_files(self) -> list[Path]:
        return [path for path in self.directory.glob("*.tmp")] + [
            path for path in self.directory.glob(".*.tmp")
        ]
