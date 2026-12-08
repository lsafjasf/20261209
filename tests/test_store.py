"""Correctness tests for the crash-safe page store."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

from pagestore import PageNotFoundError, PageStore, WalCorruptionError
from pagestore import pages as pages_module
from pagestore import wal
from tests.payloads import make_payload, payload_version


class BasicStoreTest(unittest.TestCase):
    def test_write_and_read_latest(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            store.write_page(7, make_payload(7, 1))
            store.write_page(7, make_payload(7, 2))
            store.write_page(9, make_payload(9, 1))
            self.assertEqual(payload_version(store.read_page(7)), (7, 2))
            self.assertEqual(payload_version(store.read_page(9)), (9, 1))
            store.close()

    def test_read_missing_page(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            with self.assertRaises(PageNotFoundError):
                store.read_page(404)
            store.close()

    def test_sequence_monotonic_and_persistent(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            sequences = [store.write_page(i, make_payload(i, 1)) for i in range(5)]
            self.assertEqual(sequences, [1, 2, 3, 4, 5])
            store.close()
            reopened = PageStore(root)
            seq = reopened.write_page(0, make_payload(0, 2))
            self.assertEqual(seq, 6)
            reopened.close()


class ConcurrencyTest(unittest.TestCase):
    def test_concurrent_group_commit_no_loss(self):
        writer_count = 8
        writes_per_writer = 200
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            errors: list[BaseException] = []

            def worker(writer_id: int) -> None:
                try:
                    for version in range(writes_per_writer):
                        page_id = writer_id * writes_per_writer + version
                        store.write_page(page_id, make_payload(page_id, version))
                except BaseException as exc:  # pragma: no cover - failure path
                    errors.append(exc)

            threads = [
                threading.Thread(target=worker, args=(wid,))
                for wid in range(writer_count)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(errors, [])
            self.assertEqual(
                store.stats.committed_writes, writer_count * writes_per_writer
            )
            store.checkpoint()
            store.close()

            reopened = PageStore(root)
            missing = 0
            for wid in range(writer_count):
                for version in range(writes_per_writer):
                    page_id = wid * writes_per_writer + version
                    try:
                        payload = reopened.read_page(page_id)
                    except PageNotFoundError:
                        missing += 1
                        continue
                    self.assertEqual(payload_version(payload), (page_id, version))
            self.assertEqual(missing, 0)
            reopened.close()


class CheckpointReclaimTest(unittest.TestCase):
    def test_wal_reclaim_keeps_live_writer_safe(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            store.write_page(1, make_payload(1, 1))
            store.checkpoint()
            # The active segment must still be a real directory entry.
            entries = os.listdir(store.wal_dir)
            self.assertEqual(len(entries), 1)
            store.write_page(1, make_payload(1, 2))
            store.close()
            reopened = PageStore(root)
            self.assertEqual(payload_version(reopened.read_page(1)), (1, 2))
            reopened.close()

    def test_wal_segment_rotation_and_reclaim(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root, wal_segment_bytes=512, checkpoint_interval=0.05)
            for i in range(40):
                store.write_page(i, make_payload(i, 1))
            store.checkpoint()
            segments = wal.list_segments(store.wal_dir)
            self.assertGreaterEqual(len(segments), 1)
            store.close()
            reopened = PageStore(root)
            for i in range(40):
                self.assertEqual(payload_version(reopened.read_page(i)), (i, 1))
            reopened.close()

    def test_reclaim_never_loses_uncheckpointed_frames(self):
        # Regression: segment file numbers were wrongly compared against the
        # frame-sequence watermark, deleting an active segment that still held
        # acknowledged frames and silently reverting pages to old versions.
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            for version in range(1, 30):
                store.write_page(3, make_payload(3, version))
            store.checkpoint()
            for version in range(30, 60):
                store.write_page(3, make_payload(3, version))
            store.close()
            reopened = PageStore(root)
            self.assertEqual(payload_version(reopened.read_page(3)), (3, 59))
            reopened.close()

    def test_many_checkpoints_with_steady_writes(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root, checkpoint_interval=0.02)
            for round_index in range(5):
                for page_id in range(20):
                    store.write_page(
                        page_id, make_payload(page_id, round_index + 1)
                    )
                store.checkpoint()
            store.close()
            reopened = PageStore(root)
            for page_id in range(20):
                self.assertEqual(
                    payload_version(reopened.read_page(page_id)), (page_id, 5)
                )
            reopened.close()

    def test_reads_never_go_backwards_during_checkpoint(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root, checkpoint_interval=0.01)
            stop = threading.Event()
            violations: list[tuple[int, int, int]] = []

            def reader() -> None:
                last_seq: dict[int, int] = {}
                while not stop.is_set():
                    for page_id in range(8):
                        try:
                            payload = store.read_page(page_id)
                            _pid, version = payload_version(payload)
                            if page_id in last_seq and version < last_seq[page_id]:
                                violations.append(
                                    (page_id, last_seq[page_id], version)
                                )
                            last_seq[page_id] = version
                        except PageNotFoundError:
                            pass
                    time.sleep(0.001)

            readers = [threading.Thread(target=reader) for _ in range(4)]
            for thread in readers:
                thread.start()
            for version in range(1, 100):
                for page_id in range(8):
                    store.write_page(page_id, make_payload(page_id, version))
            stop.set()
            for thread in readers:
                thread.join()
            self.assertEqual(violations, [])
            store.close()


class RecoveryTest(unittest.TestCase):
    def test_replay_without_checkpoint(self):
        # Kill before any checkpoint: everything must come back from the WAL.
        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir)
            for i in range(20):
                writer.append_batch([wal.encode_frame(i + 1, i, make_payload(i, i))])
            writer.close()
            manifest = os.path.join(root, "manifest.json")
            self.assertFalse(os.path.exists(manifest))
            reopened = PageStore(root)
            for i in range(20):
                self.assertEqual(payload_version(reopened.read_page(i)), (i, i))
            self.assertEqual(reopened.stats.frames_replayed, 20)
            reopened.close()

    def test_torn_tail_is_truncated(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            store.write_page(1, make_payload(1, 1))
            store.write_page(2, make_payload(2, 1))
            active = wal.list_segments(store.wal_dir)[-1][1]
            store.close()
            with open(active, "ab") as handle:
                handle.write(b"PWL1\x07\x00")  # partial header, never acked
                handle.flush()
                os.fsync(handle.fileno())
            reopened = PageStore(root)
            self.assertEqual(reopened.stats.torn_frames_discarded, 1)
            self.assertEqual(payload_version(reopened.read_page(1)), (1, 1))
            self.assertEqual(payload_version(reopened.read_page(2)), (2, 1))
            with self.assertRaises(PageNotFoundError):
                reopened.read_page(3)
            reopened.close()

    def test_corrupt_frame_payload_discarded_at_tail(self):
        with tempfile.TemporaryDirectory() as root:
            store = PageStore(root)
            store.write_page(1, make_payload(1, 1))
            active = wal.list_segments(store.wal_dir)[-1][1]
            store.close()
            frame = wal.encode_frame(2, 5, make_payload(5, 1))
            damaged = frame[:-3] + b"\x00\x00\x00"
            with open(active, "ab") as handle:
                handle.write(damaged)
                handle.flush()
                os.fsync(handle.fileno())
            reopened = PageStore(root)
            self.assertEqual(reopened.stats.torn_frames_discarded, 1)
            self.assertEqual(payload_version(reopened.read_page(1)), (1, 1))
            with self.assertRaises(PageNotFoundError):
                reopened.read_page(5)
            reopened.close()

    def test_sealed_segment_corruption_is_fatal(self):
        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir, segment_bytes=256)
            for i in range(30):
                writer.append_batch([wal.encode_frame(i + 1, i, make_payload(i, 1))])
            writer.close()
            segments = wal.list_segments(os.path.join(root, "wal"))
            self.assertGreater(len(segments), 1)
            sealed = segments[0][1]
            with open(sealed, "r+b") as handle:
                handle.seek(wal.HEADER_SIZE)
                handle.write(b"\xff\xff\xff\xff")
            with self.assertRaises((WalCorruptionError, wal.TornFrame)):
                PageStore(root)

    def test_manifest_loss_falls_back_to_full_replay(self):
        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir)
            for i in range(10):
                writer.append_batch([wal.encode_frame(i + 1, i, make_payload(i, 1))])
            writer.close()
            # No manifest and no materialised pages: recovery must rebuild
            # everything from the WAL alone.
            reopened = PageStore(root)
            self.assertGreater(reopened.stats.frames_replayed, 0)
            for i in range(10):
                self.assertEqual(payload_version(reopened.read_page(i)), (i, 1))
            reopened.close()

    def test_recovery_replays_only_latest_page_version(self):
        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir)
            frames = []
            for seq in range(1, 501):
                page_id = seq % 10
                frames.append(wal.encode_frame(seq, page_id, make_payload(page_id, seq)))
            writer.append_batch(frames)
            writer.close()
            reopened = PageStore(root)
            self.assertEqual(reopened.stats.frames_replayed, 500)
            # Only 10 distinct page files exist, each at its highest seq.
            on_disk = pages_module.list_page_files(reopened.pages_dir)
            self.assertEqual(len(on_disk), 10)
            for page_id in range(10):
                seq, payload = pages_module.read_page(reopened.pages_dir, page_id)
                # seq values 1..500 map to page seq % 10; highest seq wins.
                expected_seq = max(s for s in range(1, 501) if s % 10 == page_id)
                self.assertEqual(seq, expected_seq)
                self.assertEqual(payload_version(payload), (page_id, expected_seq))
            reopened.close()

    def test_recovery_time_bounded(self):
        import time

        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir)
            batch = [
                wal.encode_frame(seq, seq % 500, b"r" * 64)
                for seq in range(1, 20001)
            ]
            writer.append_batch(batch)
            writer.close()
            started = time.monotonic()
            reopened = PageStore(root)
            elapsed = time.monotonic() - started
            self.assertLess(elapsed, 30.0)
            self.assertEqual(reopened.stats.frames_replayed, 20000)
            reopened.close()

    def test_pending_checkpoint_window_replays_wal(self):
        # Crash between phase 2 (pending published) and phase 3 (confirmed):
        # the manifest carries a pending watermark while the WAL still holds
        # every frame.  Recovery must rebuild all pages and never drop frames.
        with tempfile.TemporaryDirectory() as root:
            wal_dir = os.path.join(root, "wal")
            os.makedirs(wal_dir, exist_ok=True)
            writer = wal.WalWriter(wal_dir)
            for seq in range(1, 41):
                page_id = seq % 5
                writer.append_batch(
                    [wal.encode_frame(seq, page_id, make_payload(page_id, seq))]
                )
            writer.close()
            pages_module.publish_manifest(root, wal_durable_seq=0, wal_pending_seq=40)
            reopened = PageStore(root)
            self.assertEqual(reopened.stats.frames_replayed, 40)
            for page_id in range(5):
                _pid, version = payload_version(reopened.read_page(page_id))
                expected = max(s for s in range(1, 41) if s % 5 == page_id)
                self.assertEqual(version, expected)
            manifest_after = pages_module.load_manifest(root)
            self.assertEqual(manifest_after, 40)
            self.assertEqual(pages_module.load_manifest_pending(root), 0)
            reopened.close()
