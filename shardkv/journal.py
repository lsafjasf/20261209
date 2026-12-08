"""Durable-ish migration journal.

Records every migration state transition as one JSON line. The in-memory list
is always available; when ``path`` is given each record is fsynced so an
interrupted coordinator can reconstruct where each slot job stopped and resume
with idempotent frame application.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any


class MigrationJournal:
    def __init__(self, path: str | Path | None = None):
        self.path = Path(path) if path else None
        self._records: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            if self.path.exists():
                self.replay()

    def append(self, job_id: str, phase: str, **fields: Any) -> dict[str, Any]:
        record = {
            "ts": time.time(),
            "job_id": job_id,
            "phase": phase,
            **fields,
        }
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        with self._lock:
            self._records.append(record)
            if self.path is not None:
                with self.path.open("a", encoding="utf-8") as handle:
                    handle.write(line + "\n")
                    handle.flush()
                    os.fsync(handle.fileno())
        return record

    def replay(self) -> list[dict[str, Any]]:
        if self.path is None or not self.path.exists():
            return list(self._records)
        records: list[dict[str, Any]] = []
        with self.path.open("r", encoding="utf-8", errors="ignore") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    # Torn tail frame from a killed process: ignore it.
                    continue
        with self._lock:
            self._records = records
        return records

    def phases_for(self, job_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [r for r in self._records if r.get("job_id") == job_id]

    def latest_phase(self, job_id: str) -> str | None:
        phases = self.phases_for(job_id)
        return phases[-1]["phase"] if phases else None

    def __len__(self) -> int:
        with self._lock:
            return len(self._records)
