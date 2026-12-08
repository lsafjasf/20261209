"""Two-store atomic commit coordinator.

Commit protocol (apply-then-commit, roll-forward recovery):
1. PREPARED record (full op list) is fsynced to the journal.
2. Ops are applied to store A then store B, each with a deterministic
   idempotency key derived from the tx id.
3. COMMITTED record is fsynced -- this is the single atomic visibility
   point. Before it, readers see nothing of the tx; after it, everything.
4. DONE record + compaction: the journal entry is dropped, so recovery
   state stays bounded no matter how many txs complete.

Crash between step 2's stores leaves a PREPARED entry: store A holds
invisible data, store B nothing. `recover()` replays the op list; store A
dedupes by op id (zero duplicate side effects), store B applies, then the
tx becomes visible and is compacted away.
"""

from __future__ import annotations

from pathlib import Path

from .journal import Journal
from .stores import KVStore


class Coordinator:
    def __init__(self, workdir):
        workdir = Path(workdir)
        self.journal = Journal(workdir / "journal.log")
        self.store_a = KVStore(workdir / "store_a.json", name="A")
        self.store_b = KVStore(workdir / "store_b.json", name="B")

    @staticmethod
    def _ops(tx_id, writes_a, writes_b):
        ops = []
        for i, (key, value) in enumerate(writes_a):
            ops.append(
                {"store": "a", "op_id": f"{tx_id}/a/{i}", "key": key, "value": value}
            )
        for i, (key, value) in enumerate(writes_b):
            ops.append(
                {"store": "b", "op_id": f"{tx_id}/b/{i}", "key": key, "value": value}
            )
        return ops

    def _apply_all(self, tx_id, ops):
        for op in ops:
            store = self.store_a if op["store"] == "a" else self.store_b
            store.apply(op["op_id"], op["key"], op["value"], tx_id)

    def commit(self, tx_id, writes_a, writes_b):
        """Atomically commit writes spanning both stores."""
        ops = self._ops(tx_id, writes_a, writes_b)
        self.journal.prepare(tx_id, ops)
        self._apply_all(tx_id, ops)
        self.journal.commit(tx_id)
        self.journal.done(tx_id)
        self.journal.compact()

    def recover(self):
        """Roll forward every interrupted tx; safe to call repeatedly."""
        for tx in self.journal.pending():
            self._apply_all(tx["tx_id"], tx["ops"])
            self.journal.commit(tx["tx_id"])
            self.journal.done(tx["tx_id"])
        self.journal.compact()

    def read(self, store, key):
        """Externally visible read: uncommitted partial state is hidden."""
        store = self.store_a if store == "a" else self.store_b
        return store.read_visible(key, self.journal)
