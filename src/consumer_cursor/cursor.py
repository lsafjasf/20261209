"""Durable consumer cursor checkpoint.

The checkpoint is a single dense offset (the next record offset to consume).
It is published atomically via ``temp file -> fsync -> rename -> dir fsync``,
so a crash never leaves a half-written cursor.  The file is O(1) in the
number of records: recovery bookkeeping does not grow with the backlog.

Safety direction when the checkpoint is unreadable: restart from offset 0.
Replaying is safe because the effect sink is idempotent; jumping to the tail
would skip records, which is a hard invariant violation.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

FORMAT = "consumer-cursor/1"


@dataclass
class CursorState:
    committed_offset: int = 0
    commits: int = 0
    updated_at: float = 0.0
    fallback_reason: str = ""


def fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class CursorCheckpoint:
    def __init__(self, path: str | os.PathLike[str]):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = CursorState()
        self._loaded = False

    def load(self) -> CursorState:
        """Load the cursor; missing/corrupt files yield offset 0 (safe replay)."""
        if not self.path.exists():
            self.state = CursorState(committed_offset=0, fallback_reason="missing")
            self._loaded = True
            return self.state
        try:
            raw = self.path.read_bytes()
            data = json.loads(raw.decode("utf-8"))
            offset = int(data["committed_offset"])
            if offset < 0 or data.get("format") != FORMAT:
                raise ValueError("bad checkpoint payload")
            self.state = CursorState(
                committed_offset=offset,
                commits=int(data.get("commits", 0)),
                updated_at=float(data.get("updated_at", 0.0)),
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
            self._quarantine(exc)
            self.state = CursorState(committed_offset=0, fallback_reason=f"corrupt:{type(exc).__name__}")
        self._loaded = True
        return self.state

    def _quarantine(self, exc: Exception) -> None:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        backup = self.path.with_name(f"{self.path.name}.corrupt-{stamp}-{os.getpid()}")
        try:
            os.replace(self.path, backup)
        except OSError:
            pass

    def commit(self, offset: int) -> CursorState:
        """Persist ``offset`` as the next offset to consume (atomic publish)."""
        if offset < self.state.committed_offset:
            raise ValueError(
                f"cursor cannot move backwards: {self.state.committed_offset} -> {offset}"
            )
        payload: dict[str, Any] = {
            "format": FORMAT,
            "committed_offset": offset,
            "commits": self.state.commits + 1,
            "updated_at": time.time(),
        }
        blob = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(blob)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self.path)
            fsync_directory(self.path.parent)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        self.state = CursorState(
            committed_offset=offset,
            commits=payload["commits"],
            updated_at=payload["updated_at"],
        )
        return self.state

    def size_bytes(self) -> int:
        try:
            return self.path.stat().st_size
        except OSError:
            return 0
