"""Unit tests for frame codec, durable log, cursor checkpoint and sink."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from consumer_cursor.cursor import CursorCheckpoint
from consumer_cursor.frame import CorruptFrame, TornTail, decode_frame, encode_frame
from consumer_cursor.log import RecordLog
from consumer_cursor.sink import IdempotentSink


class FrameCodecTests(unittest.TestCase):
    def test_roundtrip(self):
        payload = {"offset": 7, "event_id": "evt-7", "中文": "值", "n": 3}
        frame = encode_frame(payload)
        self.assertGreaterEqual(len(frame), 8)
        header = frame[:8]
        length = int.from_bytes(header[:4], "big")
        self.assertEqual(length, len(frame) - 8)
        decoded = decode_frame(7, header, frame[8:])
        self.assertEqual(decoded.payload, payload)

    def test_crc_corruption_detected(self):
        frame = bytearray(encode_frame({"offset": 1, "x": 1}))
        frame[-1] ^= 0xFF
        with self.assertRaises(CorruptFrame):
            decode_frame(0, bytes(frame[:8]), bytes(frame[8:]))

    def test_torn_header_and_body(self):
        with self.assertRaises(TornTail):
            decode_frame(0, b"\x00\x00\x00\x0a", b"")
        full = encode_frame({"a": "b" * 20})
        with self.assertRaises(TornTail):
            decode_frame(0, full[:8], full[8:-3])


class RecordLogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "log.bin"

    def tearDown(self):
        self.tmp.cleanup()

    def _records(self, n):
        return [{"offset": i, "event_id": f"evt-{i:06d}"} for i in range(n)]

    def test_append_scan_and_batch_offsets(self):
        with RecordLog(self.path) as log:
            first = log.append_frames(self._records(100), sync=True)
            self.assertEqual(first, 0)
            self.assertEqual(log.count_frames(), 100)
            self.assertEqual(list(log.scan_from(0))[0]["offset"], 0)
            tail = log.read_batch(90, 10)
            self.assertEqual([r["offset"] for r in tail], list(range(90, 100)))
            self.assertEqual(log.verify(), 100)

    def test_reopen_persists(self):
        with RecordLog(self.path) as log:
            log.append_frames(self._records(50))
        with RecordLog(self.path) as log:
            self.assertEqual(log.count_frames(), 50)
            self.assertEqual(log.read_batch(40, 20)[0]["offset"], 40)

    def test_torn_tail_is_visible_and_repairable(self):
        with RecordLog(self.path) as log:
            log.append_frames(self._records(10))
            good_size = log.size_bytes
            with open(self.path, "ab") as handle:
                handle.write(encode_frame({"offset": 10, "event_id": "evt-10"})[:17])
            log._size = self.path.stat().st_size
            with self.assertRaises(TornTail):
                list(log.scan_from(0))
            kept = log.repair_torn_tail()
            self.assertEqual(kept, 10)
            self.assertEqual(log.size_bytes, good_size)
            self.assertEqual(log.verify(), 10)


class CursorCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "cursor.json"

    def tearDown(self):
        self.tmp.cleanup()

    def test_missing_starts_at_zero(self):
        cp = CursorCheckpoint(self.path)
        state = cp.load()
        self.assertEqual(state.committed_offset, 0)
        self.assertEqual(state.fallback_reason, "missing")

    def test_atomic_commit_and_reload(self):
        cp = CursorCheckpoint(self.path)
        cp.load()
        cp.commit(12345)
        self.assertLess(cp.size_bytes(), 4096)
        again = CursorCheckpoint(self.path)
        state = again.load()
        self.assertEqual(state.committed_offset, 12345)
        self.assertEqual(state.commits, 1)
        data = json.loads(self.path.read_text())
        self.assertEqual(data["format"], "consumer-cursor/1")
        self.assertNotIn("seen", data)

    def test_backwards_commit_rejected(self):
        cp = CursorCheckpoint(self.path)
        cp.load()
        cp.commit(10)
        with self.assertRaises(ValueError):
            cp.commit(9)

    def test_corrupt_checkpoint_falls_back_to_zero_and_quarantines(self):
        self.path.write_text("{not json", encoding="utf-8")
        cp = CursorCheckpoint(self.path)
        state = cp.load()
        self.assertEqual(state.committed_offset, 0)
        self.assertTrue(state.fallback_reason.startswith("corrupt"))
        quarantined = list(Path(self.tmp.name).glob("cursor.json.corrupt-*"))
        self.assertEqual(len(quarantined), 1)
        cp.commit(0)  # safe replay baseline can be republished
        self.assertEqual(CursorCheckpoint(self.path).load().committed_offset, 0)


class IdempotentSinkTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name) / "sink"

    def tearDown(self):
        self.tmp.cleanup()

    def test_upsert_is_idempotent_and_durable(self):
        sink = IdempotentSink(self.dir, compact_after_frames=10_000)
        self.assertFalse(sink.upsert("o-1", {"v": "a"}))
        self.assertTrue(sink.upsert("o-1", {"v": "a"}))
        sink.upsert("o-2", {"v": "b"})
        sink.sync_batch()
        self.assertEqual(sink.unique_count(), 2)
        self.assertEqual(sink.stats.duplicate_upserts, 1)
        sink.close()

        reopened = IdempotentSink(self.dir, compact_after_frames=10_000)
        self.assertEqual(reopened.unique_count(), 2)
        self.assertEqual(reopened.rows()["o-1"]["v"], "a")
        # Replaying the same key after restart stays collapsed.
        self.assertTrue(reopened.upsert("o-1", {"v": "a"}))
        reopened.sync_batch()
        self.assertEqual(reopened.unique_count(), 2)
        reopened.close()

    def test_compaction_caps_wal_and_preserves_rows(self):
        sink = IdempotentSink(self.dir, compact_after_frames=32)
        for i in range(200):
            sink.upsert(f"o-{i % 50}", {"i": i})
            if i % 10 == 9:
                sink.sync_batch()
        sink.sync_batch()
        self.assertGreaterEqual(sink.stats.compactions, 1)
        self.assertEqual(sink.unique_count(), 50)
        self.assertLess(sink.wal_bytes(), 64 * 1024)
        sink.close()

        reopened = IdempotentSink(self.dir, compact_after_frames=32)
        self.assertEqual(reopened.unique_count(), 50)
        self.assertEqual(reopened.rows()["o-49"]["i"], 199)
        reopened.close()

    def test_torn_wal_tail_repaired_before_new_appends(self):
        sink = IdempotentSink(self.dir, compact_after_frames=10_000)
        for i in range(5):
            sink.upsert(f"o-{i}", {"i": i})
        sink.sync_batch()
        sink.close()

        wal = self.dir / "effects.wal"
        with open(wal, "ab") as handle:
            handle.write(encode_frame({"key": "o-99", "value": {"i": 99}})[:13])

        repaired = IdempotentSink(self.dir, compact_after_frames=10_000)
        self.assertEqual(repaired.unique_count(), 5)
        repaired.upsert("o-10", {"i": 10})
        repaired.sync_batch()
        repaired.close()

        reopened = IdempotentSink(self.dir, compact_after_frames=10_000)
        self.assertEqual(reopened.unique_count(), 6)
        self.assertEqual(reopened.rows()["o-10"]["i"], 10)
        reopened.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
