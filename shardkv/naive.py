"""The naive scaling design that exhibits the reported incident.

This is a *reference buggy implementation*, kept so the acceptance suite can
reproduce the original failure and prove the audit oracle has teeth. It has
all three root defects from the task report:

1. Routing uses ``hash(key) % node_count`` and the node count changes the
   instant a resize is requested: adding/removing a node remaps almost every
   key to a different node (the "same key briefly lands on different nodes"
   window is not managed by any epoch/table protocol).
2. The routing switch happens before data migration finishes; migration is a
   blind background copy with no barrier/verification, so reads for remapped
   keys hit nodes that do not have the data yet (empty reads) and copies can
   overwrite newer writes.
3. There is no ``write_id`` idempotency ledger and no owner fencing: retries
   or in-flight writes during the ambiguous window are applied more than once
   / to both old and new owners (duplicate writes).

It is intentionally small and only used by tests / the demo contrast.
"""

from __future__ import annotations

import threading
import time
from collections import Counter

from .routing import stable_hash64


class NaiveShardCluster:
    def __init__(self, node_count: int = 3, copy_delay_ms: float = 0.0):
        self.node_count = node_count
        # One plain dict per node index; node ids are just indices here.
        self.shards: list[dict[str, bytes]] = [dict() for _ in range(node_count)]
        self._lock = threading.RLock()
        self.copy_delay_ms = copy_delay_ms
        self.applied_writes: list[tuple[str, str]] = []  # (write_id, key) per apply
        self.write_apply_counts: Counter[str] = Counter()
        self.empty_reads = 0
        self._migrators: list[threading.Thread] = []

    def route_index(self, key: str, node_count: int | None = None) -> int:
        count = self.node_count if node_count is None else node_count
        return stable_hash64("naive-mod", key) % count

    def put(self, key: str, value: bytes, write_id: str | None = None) -> None:
        idx = self.route_index(key)
        with self._lock:
            self.shards[idx][key] = bytes(value)
            if write_id is not None:
                # BUG: no idempotency check; every call is a new effect.
                self.write_apply_counts[write_id] += 1
                self.applied_writes.append((write_id, key))

    def get(self, key: str) -> bytes | None:
        idx = self.route_index(key)
        with self._lock:
            value = self.shards[idx].get(key)
        if value is None:
            self.empty_reads += 1
        return value

    def resize(self, new_count: int, *, migrate: bool = True) -> None:
        """Naive resize: switch routing immediately, then copy in background."""
        with self._lock:
            old_shards = self.shards
            old_count = self.node_count
            if new_count > old_count:
                self.shards.extend(dict() for _ in range(new_count - old_count))
            elif new_count < old_count:
                # Dropped nodes' data is simply abandoned from routing; the
                # dicts stay referenced by the migrator snapshot below.
                self.shards = self.shards[:new_count]
            self.node_count = new_count
            snapshot = [dict(shard) for shard in old_shards]

        if migrate:
            thread = threading.Thread(
                target=self._blind_copy,
                args=(snapshot, old_count, new_count),
                daemon=True,
                name="naive-copy",
            )
            self._migrators.append(thread)
            thread.start()

    def _blind_copy(self, snapshot: list[dict[str, bytes]],
                    old_count: int, new_count: int) -> None:
        # BUG: re-route every key by the NEW modulo and blindly overwrite the
        # destination, with no barrier, version check or dedup ledger.
        for old_idx, shard in enumerate(snapshot):
            for key, value in list(shard.items()):
                if self.copy_delay_ms:
                    time.sleep(self.copy_delay_ms / 1000.0)
                new_idx = self.route_index(key, new_count)
                with self._lock:
                    if new_idx < len(self.shards):
                        self.shards[new_idx][key] = value

    def wait_migrators(self, timeout: float = 30.0) -> None:
        deadline = time.time() + timeout
        for thread in self._migrators:
            remaining = max(0.0, deadline - time.time())
            thread.join(remaining)

    def dump_all(self) -> dict[str, bytes]:
        """Best-effort union of all shard contents (with last-write-wins)."""
        merged: dict[str, bytes] = {}
        with self._lock:
            for shard in self.shards:
                merged.update(shard)
        return merged

    def duplicate_write_ids(self) -> dict[str, int]:
        return {wid: count for wid, count in self.write_apply_counts.items() if count > 1}
