import concurrent.futures
import os
import struct
import tempfile
import time
import unittest
import zlib

from durlog.wal import (
    DurableLog,
    HEADER,
    LogCorruptionError,
    MAGIC,
    _encode_envelope,
    list_segments,
    segment_path,
)


class WalTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def test_append_and_scan(self):
        log = DurableLog(self.dir)
        ids = [log.append(f"record-{i}".encode()) for i in range(200)]
        self.assertEqual(ids, list(range(200)))
        log.close()

        recovered = DurableLog(self.dir)
        records = list(recovered.scan())
        self.assertEqual(len(records), 200)
        self.assertEqual(records[0], (0, b"record-0"))
        self.assertEqual(records[-1], (199, b"record-199"))
        recovered.close()

    def test_torn_tail_is_truncated_on_recovery(self):
        log = DurableLog(self.dir)
        for i in range(50):
            log.append(f"r{i}".encode())
        log.close()

        tail = segment_path(self.dir, 0)
        with open(tail, "ab", buffering=0) as writer:
            # Simulate a torn write that never got fsync/ack: half of a frame.
            frame = MAGIC + struct.pack("<II", 999, 42) + b"abc"
            writer.write(frame)

        recovered = DurableLog(self.dir)
        records = list(recovered.scan())
        self.assertEqual(len(records), 50)
        self.assertTrue(recovered.recovery["discarded_torn_tail"])
        self.assertEqual(os.path.getsize(tail) % 1, 0)
        # New appends remain aligned and readable.
        new_id = recovered.append(b"after-crash")
        self.assertEqual(new_id, 50)
        recovered.close()

        again = DurableLog(self.dir)
        records = list(again.scan())
        self.assertEqual(len(records), 51)
        self.assertEqual(records[-1], (50, b"after-crash"))
        again.close()

    def test_corrupt_sealed_segment_fails_loudly(self):
        log = DurableLog(self.dir, segment_bytes=1024 * 1024)
        for i in range(200):
            log.append((f"r{i:04d}-" * 4096).encode())  # ~40 KiB each
        log.close()
        segments = list_segments(self.dir)
        self.assertGreater(len(segments), 1)

        first_path = segments[0][1]
        with open(first_path, "r+b", buffering=0) as writer:
            writer.seek(HEADER.size + 2)
            writer.write(b"\xff\xff\xff\xff")

        with self.assertRaises(LogCorruptionError):
            DurableLog(self.dir, segment_bytes=1024 * 1024)

    def test_segment_rotation(self):
        log = DurableLog(self.dir, segment_bytes=1024 * 1024)
        for i in range(200):
            log.append((f"record-{i:04d}:" + "x" * 10240).encode())
        log.close()
        segments = list_segments(self.dir)
        self.assertGreater(len(segments), 1)

        recovered = DurableLog(self.dir, segment_bytes=1024 * 1024)
        records = list(recovered.scan())
        self.assertEqual(len(records), 200)
        self.assertEqual([rid for rid, _ in records], list(range(200)))
        recovered.close()

    def test_concurrent_appends_all_durable(self):
        log = DurableLog(self.dir)

        def worker(worker_id):
            produced = []
            for i in range(100):
                produced.append(
                    log.append(f"w{worker_id}-{i}".encode())
                )
            return produced

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(worker, range(8)))
        all_ids = [rid for group in results for rid in group]
        self.assertEqual(sorted(all_ids), list(range(800)))
        log.close()

        recovered = DurableLog(self.dir)
        records = list(recovered.scan())
        self.assertEqual(len(records), 800)
        recovered.close()

    def test_reopen_preserves_next_id(self):
        log = DurableLog(self.dir)
        log.append(b"a")
        log.append(b"b")
        log.close()
        reopened = DurableLog(self.dir)
        self.assertEqual(reopened.append(b"c"), 2)
        reopened.close()

        last = DurableLog(self.dir)
        self.assertEqual([rid for rid, _ in last.scan()], [0, 1, 2])
        last.close()

    def test_bad_crc_in_tail_is_discarded(self):
        log = DurableLog(self.dir)
        log.append(b"good")
        log.close()

        envelope = _encode_envelope(123, b"never-acked")
        bad_crc = (zlib.crc32(envelope) ^ 0xDEADBEEF) & 0xFFFFFFFF
        with open(segment_path(self.dir, 0), "ab", buffering=0) as writer:
            writer.write(HEADER.pack(MAGIC, len(envelope), bad_crc))
            writer.write(envelope)

        recovered = DurableLog(self.dir)
        records = list(recovered.scan())
        self.assertEqual(records, [(0, b"good")])
        recovered.close()


if __name__ == "__main__":
    unittest.main()
