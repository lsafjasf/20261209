"""Durability and restart behavior.

A confirmed write/delete must survive restart, and a torn (unconfirmed)
WAL tail from a simulated crash must never resurrect older data or break
replay.  These are the persistence-side guarantees behind "delete
resurrection = 0".
"""

from __future__ import annotations

import os
import tempfile
import unittest

from compactstore import CompactStore, EngineConfig
from compactstore.record import (
    FLAG_PUT,
    FLAG_TOMBSTONE,
    Record,
    encode_record,
)
from compactstore.wal import replay_wal


def _config() -> EngineConfig:
    return EngineConfig(
        memtable_bytes=4096,
        level0_file_limit=2,
        group_commit_window=0.0005,
    )


class RecoveryTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(dir="/home/hj")
        self.root = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_state_survives_many_restarts(self) -> None:
        truth: dict[bytes, bytes] = {}
        for cycle in range(6):
            store = CompactStore(self.root, _config())
            for i in range(100):
                key = f"k{i:04d}".encode()
                if i % 3 == 0:
                    store.delete(key)
                    truth.pop(key, None)
                else:
                    value = f"c{cycle}-{i}".encode()
                    store.put(key, value)
                    truth[key] = value
            store.close()

            reopened = CompactStore(self.root, _config())
            self.assertEqual(dict(reopened.scan()), truth)
            reopened.close()

    def test_delete_durable_before_ack_then_restart(self) -> None:
        store = CompactStore(self.root, _config())
        store.put("keep", b"1")
        store.put("gone", b"2")
        store.delete("gone")  # ack implies WAL fsync
        store.close()
        reopened = CompactStore(self.root, _config())
        self.assertEqual(reopened.get("keep"), b"1")
        self.assertFalse(reopened.contains("gone"))
        reopened.close()

    def test_torn_wal_tail_is_ignored_not_resurrecting(self) -> None:
        store = CompactStore(self.root, _config())
        store.put("a", b"1")
        store.delete("a")
        store.close()

        # Append a complete-looking but truncated frame to a fresh WAL,
        # mimicking a crash mid-append whose client got no acknowledgement.
        wal = os.path.join(self.root, "wal-0000099999.log")
        good = encode_record(Record(b"b", 99999, FLAG_PUT, b"2"))
        partial = encode_record(
            Record(b"c", 100000, FLAG_TOMBSTONE)
        )[:7]
        with open(wal, "wb") as fh:
            fh.write(good + partial)

        records = replay_wal(wal)
        self.assertEqual([r.key for r in records], [b"b"])

        reopened = CompactStore(self.root, _config())
        # Confirmed delete of "a" still holds; the torn tail is ignored.
        self.assertFalse(reopened.contains("a"))
        self.assertEqual(reopened.get("b"), b"2")
        reopened.close()


if __name__ == "__main__":
    unittest.main()
