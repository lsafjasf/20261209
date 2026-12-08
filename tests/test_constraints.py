"""Non-functional constraints: frame overhead, load continuity, RTO."""

from __future__ import annotations

import time
import unittest

from partitionlog import PartitionLog, recover_log
from partitionlog.framing import encode_frame
from tests.helpers import temporary_partition, log_path


class ConstraintTest(unittest.TestCase):
    def test_batch_frame_overhead_is_small_for_normal_batches(self):
        batches = 100
        records_per_batch = 100
        payload_size = 256
        payload = bytes((index * 7 + 3) % 256 for index in range(payload_size))

        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                for batch in range(batches):
                    log.append_batch(
                        [payload + f"-{batch}-{i}".encode() for i in range(records_per_batch)],
                        fsync=False,
                    )
            log_bytes = log_path(directory).stat().st_size

        payload_total = batches * records_per_batch * payload_size
        overhead = log_bytes - payload_total
        overhead_ratio = overhead / payload_total
        # 38-byte frame header + 4-byte record length prefixes dominate.
        self.assertLess(overhead_ratio, 0.05, f"frame overhead ratio {overhead_ratio:.4f} too large")
        # Exact structural expectation: 38 fixed bytes/frame + 4 length bytes/record.
        expected_min = batches * 38 + batches * records_per_batch * 4
        self.assertGreaterEqual(overhead, expected_min)

    def test_durable_batch_append_preserves_continuity_under_load(self):
        batches = 200
        records_per_batch = 100
        payload_size = 256
        payload = bytes((index * 13 + 1) % 256 for index in range(payload_size))

        with temporary_partition() as directory:
            started = time.perf_counter()
            with PartitionLog(directory) as log:
                for batch in range(batches):
                    log.append_batch(
                        [payload + f":{batch}:{i}".encode() for i in range(records_per_batch)]
                    )
            append_seconds = time.perf_counter() - started

            with PartitionLog(directory) as recovered:
                frame_seqs = [frame.frame_seq for frame in recovered.frames()]
                record_seqs = [record.seq for record in recovered.records()]
                self.assertEqual(frame_seqs, list(range(1, batches + 1)))
                self.assertEqual(
                    record_seqs,
                    list(range(1, batches * records_per_batch + 1)),
                )
                report = recovered.report
                self.assertEqual(report.duplicate_sequences, 0)
                self.assertEqual(report.sequence_gaps, 0)

            records_per_second = batches * records_per_batch / append_seconds
            self.assertGreater(records_per_second, 5_000, f"throughput collapsed: {records_per_second:.0f} rec/s")

    def test_recovery_of_100000_frames_is_under_five_seconds(self):
        frames = 100_000
        payload_size = 64
        payload = b"r" * payload_size

        with temporary_partition() as directory:
            path = log_path(directory)
            buffer = bytearray()
            first_seq = 1
            for frame_seq in range(1, frames + 1):
                buffer += encode_frame(frame_seq, first_seq, [payload])
                first_seq += 1
            with open(path, "wb") as handle:
                handle.write(buffer)
                handle.flush()

            started = time.perf_counter()
            report = recover_log(path, repair=True, strict=True)
            wall_seconds = time.perf_counter() - started

            self.assertEqual(report.frame_count, frames)
            self.assertEqual(report.record_count, frames)
            self.assertEqual(report.duplicate_sequences, 0)
            self.assertEqual(report.sequence_gaps, 0)
            self.assertLess(wall_seconds, 5.0, f"recovery took {wall_seconds:.2f}s")

            # Reopening through the public API must also stay fast and continuous.
            started = time.perf_counter()
            with PartitionLog(directory) as log:
                self.assertEqual(log.frame_count, frames)
                self.assertEqual(log.record_count, frames)
            reopen_seconds = time.perf_counter() - started
            self.assertLess(reopen_seconds, 5.0)


if __name__ == "__main__":
    unittest.main()
