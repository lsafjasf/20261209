"""Basic restart-recovery and sequence continuity tests."""

from __future__ import annotations

import threading
import unittest

from partitionlog import (
    PartitionLog,
    WriterBusyError,
)
from tests.helpers import temporary_partition, run_try_open


class BasicRecoveryTest(unittest.TestCase):
    def test_batch_sequences_are_contiguous_after_restart(self):
        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                for batch in range(1, 6):
                    log.append_batch([f"b{batch}-r{i}".encode() for i in range(4)])

            with PartitionLog(directory) as log:
                for batch in range(6, 11):
                    log.append_batch([f"b{batch}-r{i}".encode() for i in range(4)])
                frames = log.frames()
                records = log.records()

            self.assertEqual([frame.frame_seq for frame in frames], list(range(1, 11)))
            self.assertEqual([record.seq for record in records], list(range(1, 41)))
            self.assertEqual(len({f.frame_seq for f in frames}), 10)
            self.assertEqual(len({r.seq for r in records}), 40)

    def test_committed_batch_context_is_visible(self):
        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                with log.batch() as batch:
                    batch.add(b"alpha").add(b"beta")
                    info = batch.commit()
                self.assertEqual(info.frame_seq, 1)
                self.assertEqual(info.record_count, 2)
                log.append_batch([b"gamma"])

            with PartitionLog(directory) as reopened:
                data = [record.data for record in reopened.records()]
                self.assertEqual(data, [b"alpha", b"beta", b"gamma"])
                self.assertEqual(reopened.record_count, 3)

    def test_concurrent_batches_assign_unique_contiguous_sequences(self):
        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                errors: list[BaseException] = []

                def worker(worker_id: int) -> None:
                    try:
                        for index in range(25):
                            log.append_batch(
                                [f"w{worker_id}-b{index}-r{record}".encode()
                                 for record in range(3)]
                            )
                    except BaseException as exc:  # pragma: no cover - asserted below
                        errors.append(exc)

                threads = [threading.Thread(target=worker, args=(wid,)) for wid in range(8)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=30)

                self.assertEqual(errors, [])
                self.assertEqual(log.frame_count, 200)
                self.assertEqual(log.record_count, 600)

            with PartitionLog(directory) as reopened:
                frame_seqs = [frame.frame_seq for frame in reopened.frames()]
                record_seqs = [record.seq for record in reopened.records()]
                self.assertEqual(frame_seqs, list(range(1, 201)))
                self.assertEqual(record_seqs, list(range(1, 601)))

    def test_context_batch_rolls_back_without_commit(self):
        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                log.append_batch([b"committed"])
                with log.batch() as batch:
                    batch.add(b"pending-one").add(b"pending-two")
                    self.assertIsNone(batch.info)
                self.assertEqual(log.record_count, 1)

            with PartitionLog(directory) as reopened:
                self.assertEqual([r.data for r in reopened.records()], [b"committed"])

    def test_empty_batch_and_missing_sequence_are_rejected(self):
        from partitionlog.errors import EmptyBatchError, SequenceGapError
        from partitionlog.recovery import recover_log
        from tests.helpers import write_raw_frame, log_path

        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                with self.assertRaises(EmptyBatchError):
                    log.append_batch([])
                with self.assertRaises(EmptyBatchError):
                    with log.batch() as batch:
                        batch.commit()

            with temporary_partition() as directory:
                write_raw_frame(directory, 1, 1, [b"a"])
                write_raw_frame(directory, 3, 2, [b"b"])  # frame seq gap
                with self.assertRaises(SequenceGapError):
                    recover_log(log_path(directory), repair=True, strict=True)

            with temporary_partition() as directory:
                write_raw_frame(directory, 1, 1, [b"a"])
                write_raw_frame(directory, 1, 2, [b"b"])  # duplicate frame seq
                with self.assertRaises(Exception):
                    PartitionLog(directory)

    def test_multiple_restarts_and_new_appends_keep_continuity(self):
        with temporary_partition() as directory:
            expected_total = 0
            for restart in range(4):
                with PartitionLog(directory) as log:
                    batches = 3
                    for _ in range(batches):
                        log.append_batch([f"r{restart}-{expected_total}".encode()])
                        expected_total += 1
                    self.assertEqual(log.frame_count, expected_total)

            with PartitionLog(directory) as final_log:
                final_log.append_batch([b"after-final-restart"])
                seqs = [record.seq for record in final_log.records()]
                self.assertEqual(seqs, list(range(1, expected_total + 2)))
                frame_seqs = [frame.frame_seq for frame in final_log.frames()]
                self.assertEqual(frame_seqs, list(range(1, expected_total + 2)))

    def test_second_process_writer_is_rejected(self):
        with temporary_partition() as directory:
            with PartitionLog(directory) as log:
                self.assertTrue(log.path.exists())
                result = run_try_open(directory)
                self.assertNotEqual(result.returncode, 0, msg=result.stdout + result.stderr)
                self.assertIn("WRITER_BUSY", result.stderr)
                self.assertIn("WriterBusyError", result.stderr)

            # After the first writer closes, a new process may acquire it.
            result = run_try_open(directory)
            self.assertEqual(result.returncode, 0, msg=result.stderr)
            self.assertIn("OPEN_OK", result.stdout)

    def test_uncommitted_batch_is_never_persisted(self):
        with temporary_partition() as directory:
            log = PartitionLog(directory)
            log.append_batch([b"durable"])
            batch = log.batch()
            batch.add(b"never-written")
            batch.add(b"also-never")
            batch.rollback()
            log.close()

            raw = log_path_bytes(directory)
            self.assertNotIn(b"never-written", raw)
            self.assertNotIn(b"also-never", raw)

            with PartitionLog(directory) as reopened:
                self.assertEqual([r.data for r in reopened.records()], [b"durable"])


def log_path_bytes(directory) -> bytes:
    from tests.helpers import log_path

    return log_path(directory).read_bytes()


if __name__ == "__main__":
    unittest.main()
