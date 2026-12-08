"""Crash recovery: torn tails, sequence corruption and real SIGKILL runs."""

from __future__ import annotations

import unittest

from partitionlog import PartitionLog, recover_log, verify_continuity
from partitionlog.errors import SequenceError
from tests.helpers import (
    temporary_partition,
    log_path,
    write_raw_frame,
    spawn_worker,
    wait_for_line,
)


class CrashRecoveryTest(unittest.TestCase):
    def test_duplicate_and_gap_frames_are_rejected(self):
        with temporary_partition() as directory:
            write_raw_frame(directory, 1, 1, [b"a"])
            write_raw_frame(directory, 2, 2, [b"b"])
            write_raw_frame(directory, 2, 3, [b"dup"])
            contracts = verify_continuity(log_path(directory))
            self.assertGreaterEqual(contracts["duplicate_sequences"], 1)
            with self.assertRaises(SequenceError):
                recover_log(log_path(directory), repair=True, strict=True)

        with temporary_partition() as directory:
            write_raw_frame(directory, 1, 1, [b"a"])
            write_raw_frame(directory, 4, 2, [b"gap"])
            contracts = verify_continuity(log_path(directory))
            self.assertGreaterEqual(contracts["sequence_gaps"], 1)
            with self.assertRaises(SequenceError):
                recover_log(log_path(directory), repair=True, strict=True)

    def test_every_partial_last_frame_is_repaired_without_gap_or_duplicate(self):
        cuts = [1, 2, 3, 7, 16, 64, 128, 256]
        for cut in cuts:
            with self.subTest(cut_bytes=cut):
                with temporary_partition() as directory:
                    for frame_seq in range(1, 5):
                        write_raw_frame(
                            directory,
                            frame_seq,
                            (frame_seq - 1) * 3 + 1,
                            [f"f{frame_seq}-r{i}".encode() for i in range(3)],
                        )
                    fifth = write_raw_frame(
                        directory,
                        5,
                        13,
                        [b"torn-record-0-" + b"x" * 96,
                         b"torn-record-1-" + b"y" * 96,
                         b"torn-record-2-" + b"z" * 96],
                    )
                    last_frame_size = len(fifth)
                    self.assertLess(cut, last_frame_size)

                    path = log_path(directory)
                    with open(path, "r+b") as handle:
                        handle.truncate(path.stat().st_size - cut)

                    report = recover_log(path, repair=True, strict=True)
                    self.assertTrue(report.repaired_torn_tail)
                    self.assertEqual(report.frame_count, 4)
                    self.assertEqual(report.record_count, 12)
                    self.assertEqual(report.duplicate_sequences, 0)
                    self.assertEqual(report.sequence_gaps, 0)

                    with PartitionLog(directory) as log:
                        self.assertEqual(log.frame_count, 4)
                        info = log.append_batch([b"after-repair"])
                        self.assertEqual(info.frame_seq, 5)
                        self.assertEqual(info.first_seq, 13)
                        seqs = [record.seq for record in log.records()]
                        self.assertEqual(seqs, list(range(1, 14)))

    def test_subprocess_sigkill_after_durable_batches(self):
        with temporary_partition() as directory:
            ready = directory / "ready.txt"
            proc = spawn_worker(
                directory,
                "--batches", "80",
                "--records-per-batch", "25",
                "--payload-size", "128",
                "--delay-ms", "15",
                ready_file=ready,
            )
            try:
                wait_for_line(ready, "COMMITTED 20", timeout=40)
                proc.kill()
                _out, err = proc.communicate(timeout=15)
                self.assertEqual(proc.returncode, -9, msg=err.decode(errors="replace"))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=10)

            report = recover_log(log_path(directory), repair=True, strict=True)
            self.assertGreaterEqual(report.frame_count, 20)
            self.assertEqual(report.duplicate_sequences, 0)
            self.assertEqual(report.sequence_gaps, 0)

            with PartitionLog(directory) as log:
                frame_seqs = [frame.frame_seq for frame in log.frames()]
                record_seqs = [record.seq for record in log.records()]
                self.assertEqual(frame_seqs, list(range(1, log.frame_count + 1)))
                self.assertEqual(record_seqs, list(range(1, log.record_count + 1)))
                before = log.frame_count
                info = log.append_batch([b"post-kill"])
                self.assertEqual(info.frame_seq, before + 1)

    def test_subprocess_torn_tail_sigkill_is_truncated(self):
        with temporary_partition() as directory:
            ready = directory / "ready.txt"
            proc = spawn_worker(
                directory,
                "--batches", "12",
                "--records-per-batch", "10",
                "--payload-size", "64",
                "--torn-final",
                "--torn-fraction", "2",
                ready_file=ready,
            )
            try:
                wait_for_line(ready, "TORN", timeout=40)
                proc.kill()
                _out, err = proc.communicate(timeout=15)
                self.assertEqual(proc.returncode, -9, msg=err.decode(errors="replace"))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=10)

            report = recover_log(log_path(directory), repair=True, strict=True)
            self.assertTrue(report.repaired_torn_tail)
            self.assertGreater(report.truncated_bytes, 0)
            self.assertEqual(report.frame_count, 12)
            self.assertEqual(report.record_count, 120)
            self.assertEqual(report.duplicate_sequences, 0)
            self.assertEqual(report.sequence_gaps, 0)

            with PartitionLog(directory) as log:
                info = log.append_batch([b"after-torn-repair"])
                self.assertEqual(info.frame_seq, 13)
                self.assertEqual(info.first_seq, 121)
                seqs = [record.seq for record in log.records()]
                self.assertEqual(seqs[-1], 121)
                self.assertEqual(seqs, list(range(1, 122)))


if __name__ == "__main__":
    unittest.main()
