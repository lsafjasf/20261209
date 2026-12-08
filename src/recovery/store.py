"""Durable recovery state: atomic checkpoints plus an append-only completion journal.

Layout inside the state directory:
    checkpoint.json  - atomically replaced snapshot {"watermark": int, "tail": [seq, ...]}
    journal.log      - 8-byte big-endian seqs completed since the checkpoint

Durability rules:
  * A completion is journaled (flush + fsync) BEFORE the processor considers the
    record done, so a crash can never lose a finished record (no skipped records).
  * A checkpoint is written to a temp file, fsynced, then atomically renamed over
    the old one; the journal is truncated only after the rename succeeds. A crash
    anywhere in this sequence leaves a consistent (checkpoint, journal) pair.
"""

from __future__ import annotations

import json
import os
import struct
from pathlib import Path

_RECORD = struct.Struct(">q")


class StateStore:
    def __init__(self, path):
        self._dir = Path(path)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._checkpoint_path = self._dir / "checkpoint.json"
        self._journal_path = self._dir / "journal.log"
        self._journal = open(self._journal_path, "ab")

    def close(self):
        self._journal.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def load(self):
        """Return (watermark, completed_seqs) merged from checkpoint and journal."""
        watermark = 0
        completed = set()
        if self._checkpoint_path.exists():
            data = json.loads(self._checkpoint_path.read_text())
            watermark = data["watermark"]
            completed.update(data["tail"])
        if self._journal_path.exists():
            raw = self._journal_path.read_bytes()
            for off in range(0, len(raw) - len(raw) % _RECORD.size, _RECORD.size):
                completed.add(_RECORD.unpack_from(raw, off)[0])
        return watermark, completed

    def append_completion(self, seq):
        """Durably record that `seq` finished. Fsyncs before returning."""
        self._journal.write(_RECORD.pack(seq))
        self._journal.flush()
        os.fsync(self._journal.fileno())

    def checkpoint(self, watermark, completed_tail):
        """Atomically persist the compacted state, then truncate the journal."""
        tmp = self._dir / "checkpoint.json.tmp"
        with open(tmp, "w") as fh:
            json.dump({"watermark": watermark, "tail": sorted(completed_tail)}, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._checkpoint_path)
        self._journal.close()
        self._journal = open(self._journal_path, "wb")
        self._journal.flush()
        os.fsync(self._journal.fileno())

    def state_size(self):
        """Total bytes of durable state currently on disk."""
        total = 0
        for name in ("checkpoint.json", "journal.log"):
            path = self._dir / name
            if path.exists():
                total += path.stat().st_size
        return total
