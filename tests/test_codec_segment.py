import os
import struct
import tempfile
import unittest

from mergekv.codec import Entry, pack_record, unpack_record
from mergekv.errors import MergeConflict, SegmentCorruption
from mergekv.segment import (
    Segment,
    SegmentWriter,
    merge_segments_to_file,
)


class CodecTests(unittest.TestCase):
    def test_record_roundtrip(self):
        for value in (b"", b"x", b"value" * 100, None):
            raw = pack_record(b"key", Entry(7, value))
            key, entry, end = unpack_record(raw)
            self.assertEqual(key, b"key")
            self.assertEqual(entry, Entry(7, value))
            self.assertEqual(end, len(raw))

    def test_record_checksum_rejects_tamper(self):
        raw = bytearray(pack_record(b"key", Entry(1, b"value")))
        raw[-5] ^= 0x40
        with self.assertRaises(SegmentCorruption):
            unpack_record(bytes(raw))


class SegmentTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "segment.mkv")

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self, entries, max_bytes=1024 * 1024):
        writer = SegmentWriter(self.path, max_bytes=max_bytes)
        for key in sorted(entries):
            writer.add(key, entries[key])
        return writer.finish()

    def test_get_iterate_and_verify(self):
        entries = {
            b"a": Entry(1, b"1"),
            b"b": Entry(2, None),
            b"d": Entry(4, b"4"),
        }
        info = self._write(entries)
        self.assertEqual(info.count, 3)
        self.assertEqual((info.min_seq, info.max_seq), (1, 4))
        segment = Segment(7, self.path)
        try:
            self.assertEqual(segment.get(b"a"), Entry(1, b"1"))
            self.assertEqual(segment.get(b"b"), Entry(2, None))
            self.assertIsNone(segment.get(b"c"))
            self.assertEqual(
                [(k, e.seq) for k, e, _ in segment.iter_entries(b"b")],
                [(b"b", 2), (b"d", 4)],
            )
            segment.verify()
        finally:
            segment.close()

    def test_tampered_record_is_detected(self):
        self._write(
            {
                b"a": Entry(1, b"hello"),
                b"b": Entry(2, b"world"),
                b"c": Entry(3, b"tail"),
            }
        )
        # Middle record: index open reads the first and last records, while
        # the point read and full verify must catch this corruption.
        second_offset = 16 + 31
        with open(self.path, "r+b") as fh:
            fh.seek(second_offset + 21 + 1)
            byte = fh.read(1)
            fh.seek(-1, os.SEEK_CUR)
            fh.write(bytes([byte[0] ^ 0xFF]))
        segment = Segment(1, self.path)
        try:
            with self.assertRaises(SegmentCorruption):
                segment.get(b"b")
            with self.assertRaises(SegmentCorruption):
                segment.verify()
        finally:
            segment.close()

    def test_merge_deduplicates_by_sequence_and_handles_duplicates(self):
        path_a = os.path.join(self.tmp.name, "a.mkv")
        path_b = os.path.join(self.tmp.name, "b.mkv")
        wa = SegmentWriter(path_a, max_bytes=1024 * 1024)
        wa.add(b"a", Entry(1, b"old"))
        wa.add(b"c", Entry(3, b"three"))
        wa.add(b"d", Entry(4, None))
        wa.finish()
        wb = SegmentWriter(path_b, max_bytes=1024 * 1024)
        wb.add(b"a", Entry(5, b"new"))
        wb.add(b"b", Entry(6, b"bee"))
        wb.add(b"d", Entry(7, None))
        wb.finish()
        out = os.path.join(self.tmp.name, "out.mkv")
        seg_a = Segment(1, path_a)
        seg_b = Segment(2, path_b)
        try:
            info = merge_segments_to_file(
                [seg_b, seg_a],
                out,
                max_bytes=1024 * 1024,
                drop_tombstones=True,
            )
            merged = Segment(3, out)
            try:
                self.assertEqual(
                    [(k, e) for k, e, _ in merged.iter_entries()],
                    [
                        (b"a", Entry(5, b"new")),
                        (b"b", Entry(6, b"bee")),
                        (b"c", Entry(3, b"three")),
                    ],
                )
                self.assertEqual(info.count, 3)
                merged.verify()
            finally:
                merged.close()
        finally:
            seg_a.close()
            seg_b.close()

    def test_equal_sequence_with_different_values_is_an_error(self):
        path_a = os.path.join(self.tmp.name, "a.mkv")
        path_b = os.path.join(self.tmp.name, "b.mkv")
        for path, value in ((path_a, b"x"), (path_b, b"y")):
            writer = SegmentWriter(path, max_bytes=1024)
            writer.add(b"k", Entry(9, value))
            writer.finish()
        out = os.path.join(self.tmp.name, "out.mkv")
        seg_a = Segment(1, path_a)
        seg_b = Segment(2, path_b)
        try:
            with self.assertRaises(MergeConflict):
                merge_segments_to_file(
                    [seg_a, seg_b],
                    out,
                    max_bytes=1024 * 1024,
                    drop_tombstones=False,
                )
            self.assertFalse(os.path.exists(out))
        finally:
            seg_a.close()
            seg_b.close()

    def test_writer_budget_is_a_hard_limit(self):
        writer = SegmentWriter(self.path, max_bytes=64)
        with self.assertRaises(Exception):
            writer.add(b"key", Entry(1, b"value" * 10))
        writer.abort()
        self.assertFalse(os.path.exists(self.path))


if __name__ == "__main__":
    unittest.main()

