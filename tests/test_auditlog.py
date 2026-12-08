import os
import struct
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from auditlog import (
    AuditLog, IntegrityError, LogLockedError, LogUnhealthyError,
)
from auditlog.frame import HEADER_SIZE, MAGIC, encode_frame


def percentile(samples, fraction):
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(len(ordered) * fraction))
    return ordered[index]


def read_bytes(path):
    with open(path, "rb") as handle:
        return handle.read()


class ConcurrentAppendTest(unittest.TestCase):
    def test_high_concurrency_order_and_completeness(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            log = AuditLog(path, batch_size=256, batch_window_ms=1.0)
            results = []
            errors = []
            result_lock = threading.Lock()
            writers = 16
            per_writer = 100

            def worker(worker_id):
                try:
                    for item in range(per_writer):
                        result = log.append(
                            f"worker={worker_id} item={item}".encode())
                        with result_lock:
                            results.append((worker_id, item, result))
                except BaseException as exc:  # pragma: no cover - failure path
                    with result_lock:
                        errors.append(exc)

            threads = [
                threading.Thread(target=worker, args=(worker_id,))
                for worker_id in range(writers)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()

            latencies = [result.latency_ms for _, _, result in results]
            self.assertFalse(errors)
            self.assertEqual(writers * per_writer, len(results))
            self.assertLess(percentile(latencies, 0.99), 40.0)
            self.assertEqual(
                list(range(1, writers * per_writer + 1)),
                sorted(result.seq for _, _, result in results),
            )
            self.assertEqual(
                writers * per_writer, len({r.seq for _, _, r in results}))

            log.close()
            with AuditLog(path) as reopened:
                report = reopened.verify()
                records = reopened.records()
                self.assertTrue(report.healthy)
                self.assertEqual(0, report.checksum_failures)
                self.assertEqual(0, report.sequence_failures)
                self.assertEqual(0, report.chain_failures)
                self.assertEqual(0, report.tail_bytes)
                self.assertEqual(
                    list(range(1, writers * per_writer + 1)),
                    [record.seq for record in records],
                )
                payloads = {record.payload for record in records}
                expected = {
                    f"worker={worker_id} item={item}".encode()
                    for worker_id in range(writers)
                    for item in range(per_writer)
                }
                self.assertEqual(expected, payloads)

    def test_append_many_returns_one_contiguous_group(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            with AuditLog(path) as log:
                results = log.append_many(
                    [b"a", "b", {"event": "login", "user": 7}])
                self.assertEqual([1, 2, 3], [result.seq for result in results])
                self.assertEqual(3, len({result.checksum for result in results}))
                self.assertEqual(
                    ["a", "b", '{"event":"login","user":7}'],
                    [record.payload.decode() for record in log.records()],
                )

    def test_single_writer_lock_rejects_second_process(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            with AuditLog(path):
                with self.assertRaises(LogLockedError):
                    AuditLog(path)


class RestartAndTailTest(unittest.TestCase):
    def test_restart_preserves_every_old_record(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            with AuditLog(path) as log:
                for item in range(40):
                    log.append(f"before-{item}".encode())
            old_size = os.path.getsize(path)
            old_bytes = read_bytes(path)

            with AuditLog(path) as log:
                for item in range(40, 80):
                    log.append(f"after-{item}".encode())
                records = log.records()

            self.assertEqual(old_bytes, read_bytes(path)[:old_size])
            self.assertEqual(list(range(1, 81)), [r.seq for r in records])
            self.assertEqual(
                [f"before-{i}".encode() for i in range(40)]
                + [f"after-{i}".encode() for i in range(40, 80)],
                [record.payload for record in records],
            )

    def test_torn_tail_is_sealed_with_evidence(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            with AuditLog(path) as log:
                for item in range(3):
                    log.append(f"old-{item}".encode())
                last_digest = log.records()[-1].digest

            partial_frame, _ = encode_frame(
                4, time.time_ns(), b"uncommitted-tail", last_digest)
            torn = partial_frame[:70]
            with open(path, "ab") as handle:
                handle.write(torn)

            with AuditLog(path) as log:
                report = log.verify()
                self.assertEqual(len(torn), report.tail_bytes)
                self.assertTrue(report.tail_repaired)
                self.assertIsNotNone(report.tail_backup)
                self.assertEqual(torn, read_bytes(report.tail_backup))
                self.assertEqual(
                    [1, 2, 3], [record.seq for record in log.records()])
                self.assertEqual(4, log.append(b"new-record").seq)

            self.assertTrue(log.verify().healthy)

    def test_header_only_tail_is_also_repaired(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            with AuditLog(path) as log:
                log.append(b"one")
                digest = log.records()[-1].digest
            frame, _ = encode_frame(2, time.time_ns(), b"two", digest)
            with open(path, "ab") as handle:
                handle.write(frame[:HEADER_SIZE])

            with AuditLog(path) as log:
                report = log.verify()
                self.assertEqual(HEADER_SIZE, report.tail_bytes)
                self.assertTrue(report.tail_repaired)
                self.assertEqual([1], [r.seq for r in log.records()])
                self.assertEqual(2, log.append(b"two").seq)


class DamageDetectionTest(unittest.TestCase):
    def _make_log(self, path, count=5):
        with AuditLog(path) as log:
            for item in range(count):
                log.append(f"value-{item}".encode())
            return log.records()

    def test_payload_bit_flip_detected_anywhere(self):
        for index in (0, 4):
            with self.subTest(index=index), tempfile.TemporaryDirectory() as d:
                path = os.path.join(d, "audit.log")
                records = self._make_log(path)
                target = records[index]
                with open(path, "r+b") as handle:
                    handle.seek(target.offset + HEADER_SIZE + 2)
                    original = handle.read(1)
                    handle.seek(target.offset + HEADER_SIZE + 2)
                    handle.write(bytes([original[0] ^ 0x01]))

                with AuditLog(path, on_corruption="report") as log:
                    report = log.verify()
                    self.assertGreaterEqual(report.checksum_failures, 1)
                    self.assertTrue(report.corrupt)
                    issue = next(
                        i for i in report.issues
                        if i.kind == "digest_mismatch")
                    self.assertEqual(target.offset, issue.offset)
                    with self.assertRaises(IntegrityError):
                        log.records()
                    with self.assertRaises(LogUnhealthyError):
                        log.append(b"should-not-land")

                with self.assertRaises(IntegrityError):
                    AuditLog(path, on_corruption="raise")

    def test_header_corruption_detected(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            records = self._make_log(path, count=4)
            with open(path, "r+b") as handle:
                handle.seek(records[1].offset + 8)
                handle.write(b"\xff")

            with AuditLog(path, on_corruption="report") as log:
                report = log.verify()
                self.assertTrue(report.corrupt)
                self.assertGreaterEqual(report.checksum_failures, 1)
                self.assertGreater(report.unreadable_bytes, 0)
                with self.assertRaises(IntegrityError):
                    log.records()

    def test_missing_middle_frame_detected_by_gap_and_chain(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            records = self._make_log(path, count=5)
            start = records[2].offset
            end = records[3].offset
            damaged = read_bytes(path)[:start] + read_bytes(path)[end:]
            Path(path).write_bytes(damaged)

            with AuditLog(path, on_corruption="report") as log:
                report = log.verify()
                self.assertEqual(4, report.valid_records)
                self.assertGreaterEqual(report.sequence_failures, 1)
                self.assertGreaterEqual(report.chain_failures, 1)
                self.assertTrue(report.corrupt)
                with self.assertRaises(IntegrityError):
                    log.records()

    def test_swapped_frames_detected_as_out_of_order(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            records = self._make_log(path, count=4)
            first = read_bytes(path)[records[0].offset:records[1].offset]
            second = read_bytes(path)[records[1].offset:records[2].offset]
            rest = read_bytes(path)[records[2].offset:]
            Path(path).write_bytes(second + first + rest)

            with AuditLog(path, on_corruption="report") as log:
                report = log.verify()
                self.assertGreaterEqual(report.sequence_failures, 1)
                self.assertGreaterEqual(report.chain_failures, 1)
                with self.assertRaises(IntegrityError):
                    log.records()

    def test_full_scan_does_not_sample_only_the_tail(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "audit.log")
            records = self._make_log(path, count=200)
            target = records[3]
            with open(path, "r+b") as handle:
                handle.seek(target.offset + HEADER_SIZE)
                original = handle.read(1)
                handle.seek(target.offset + HEADER_SIZE)
                handle.write(bytes([original[0] ^ 0x80]))

            with AuditLog(path, on_corruption="report") as log:
                report = log.verify()
                self.assertEqual(199, report.valid_records)
                self.assertEqual(1, report.checksum_failures)
                self.assertEqual(target.offset, report.issues[0].offset)


if __name__ == "__main__":
    unittest.main()
