"""Durable write-ahead journal recording transaction lifecycle.

Record kinds:
- PREPARED  : intent + full op list, fsynced before any store write.
- COMMITTED : atomic visibility point; once fsynced the tx is visible.
- DONE      : both stores durably acked; entry eligible for compaction.

The journal is an append-only JSONL file. `compact()` rewrites it keeping
only non-DONE transactions, so recovery state stays bounded.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PREPARED = "PREPARED"
COMMITTED = "COMMITTED"
DONE = "DONE"


class Journal:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)
        self._txs = {}
        self._load()

    def _load(self):
        with self.path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                tx_id = rec["tx_id"]
                ops = rec.get("ops")
                if tx_id not in self._txs:
                    self._txs[tx_id] = {"status": rec["kind"], "ops": ops or []}
                else:
                    self._txs[tx_id]["status"] = rec["kind"]
                    if ops:
                        self._txs[tx_id]["ops"] = ops

    def _append(self, kind, tx_id, ops=None):
        rec = {"kind": kind, "tx_id": tx_id}
        if ops is not None:
            rec["ops"] = ops
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        tx = self._txs.setdefault(tx_id, {"status": kind, "ops": []})
        if ops is not None:
            tx["ops"] = ops
        tx["status"] = kind

    def prepare(self, tx_id, ops):
        if tx_id in self._txs:
            return  # idempotent re-prepare after crash
        self._append(PREPARED, tx_id, ops)

    def commit(self, tx_id):
        if self._txs[tx_id]["status"] in (COMMITTED, DONE):
            return
        self._append(COMMITTED, tx_id)

    def done(self, tx_id):
        if self._txs[tx_id]["status"] == DONE:
            return
        self._append(DONE, tx_id)

    def status(self, tx_id):
        tx = self._txs.get(tx_id)
        return tx["status"] if tx else None

    def pending(self):
        """Transactions needing recovery: prepared or committed, not done."""
        return [
            {"tx_id": tid, **tx} for tid, tx in self._txs.items() if tx["status"] != DONE
        ]

    def is_visible(self, tx_id):
        # Only an in-flight (PREPARED, not yet committed) tx is invisible.
        # DONE entries are compacted away, so an absent entry means the tx
        # completed and must remain visible.
        return self.status(tx_id) != PREPARED

    def compact(self):
        """Drop DONE entries; rewrite the file so state cannot grow forever."""
        kept = {tid: tx for tid, tx in self._txs.items() if tx["status"] != DONE}
        tmp = self.path.with_suffix(".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for tid, tx in kept.items():
                fh.write(
                    json.dumps({"kind": tx["status"], "tx_id": tid, "ops": tx["ops"]})
                    + "\n"
                )
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.path)
        self._txs = kept

    def __len__(self):
        return len(self._txs)
