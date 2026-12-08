import tempfile
import threading
import time
import unittest
from pathlib import Path

from online_capacity import (
    CapacityExceeded,
    FileBackend,
    OnlineCapacityVolume,
    ShrinkUnsafe,
)


class CapacityPublicationTests(unittest.TestCase):
    def test_expansion_is_visible_immediately_after_return(self):
        volume = OnlineCapacityVolume.in_memory(64)
        before = volume.status()
        self.assertEqual(before.capacity, 64)
        self.assertEqual(before.generation, 0)

        snapshot = volume.resize_capacity(256)

        self.assertEqual(snapshot.capacity, 256)
        self.assertEqual(snapshot.generation, 1)
        self.assertEqual(snapshot.phase, "stable")
        self.assertEqual(volume.capacity, 256)
        self.assertEqual(volume.backend.capacity(), 256)
        self.assertEqual(volume.status().capacity_mismatches, 0)

        offset = volume.write(b"z" * 200)
        self.assertEqual(offset, 0)
        self.assertEqual(volume.read(0, 200), b"z" * 200)
        volume.close()

    def test_repeated_expansions_increment_generation_and_never_drift(self):
        volume = OnlineCapacityVolume.in_memory(16)
        for expected_generation, target in enumerate((32, 64, 128, 256), start=1):
            snapshot = volume.resize_capacity(target)
            self.assertEqual(snapshot.capacity, target)
            self.assertEqual(volume.capacity, target)
            self.assertEqual(volume.backend.capacity(), target)
            self.assertEqual(snapshot.generation, expected_generation)
        self.assertEqual(volume.status().capacity_mismatches, 0)
        volume.close()

    def test_noop_resize_returns_same_generation(self):
        volume = OnlineCapacityVolume.in_memory(128)
        first = volume.resize_capacity(128)
        second = volume.resize_capacity(128)
        self.assertEqual(first.generation, 0)
        self.assertEqual(second.generation, 0)
        self.assertEqual(volume.status().resizes_completed, 0)
        volume.close()


class ShrinkSafetyTests(unittest.TestCase):
    def test_shrink_below_committed_used_is_rejected_without_state_change(self):
        volume = OnlineCapacityVolume.in_memory(128)
        payload = b"x" * 80
        volume.write(payload)

        with self.assertRaises(ShrinkUnsafe) as context:
            volume.resize_capacity(79)

        error = context.exception
        self.assertEqual(error.target, 79)
        self.assertEqual(error.safe_floor, 80)
        snapshot = volume.status()
        self.assertEqual(snapshot.capacity, 128)
        self.assertEqual(snapshot.generation, 0)
        self.assertEqual(snapshot.shrink_rejections, 1)
        self.assertEqual(volume.backend.capacity(), 128)
        self.assertEqual(volume.read(0, len(payload)), payload)

    def test_shrink_to_exact_used_is_allowed_and_data_remains_readable(self):
        volume = OnlineCapacityVolume.in_memory(128)
        payload = b"y" * 80
        volume.write(payload)

        snapshot = volume.resize_capacity(80)

        self.assertEqual(snapshot.capacity, 80)
        self.assertEqual(snapshot.generation, 1)
        self.assertEqual(volume.backend.capacity(), 80)
        self.assertEqual(volume.read(0, 80), payload)
        volume.close()

    def test_shrink_includes_live_reservations(self):
        volume = OnlineCapacityVolume.in_memory(64)
        ticket = volume.ledger.admit(40, timeout=1.0)

        with self.assertRaises(ShrinkUnsafe) as context:
            volume.resize_capacity(39)
        self.assertEqual(context.exception.safe_floor, 40)
        self.assertEqual(volume.status().reserved, 40)

        volume.ledger.commit(ticket)
        with self.assertRaises(ShrinkUnsafe):
            volume.resize_capacity(39)

        snapshot = volume.resize_capacity(40)
        self.assertEqual(snapshot.capacity, 40)
        self.assertEqual(volume.read(0, 40), b"\x00" * 40)
        volume.close()

    def test_concurrent_shrink_cannot_discard_committed_bytes(self):
        volume = OnlineCapacityVolume.in_memory(65536, write_timeout=2.0)
        records = []
        records_lock = threading.Lock()
        stop = threading.Event()

        def writer(worker_id: int):
            rng = __import__("random").Random(worker_id)
            for _ in range(40):
                if stop.is_set():
                    return
                size = rng.randrange(16, 80)
                payload = bytes(
                    (worker_id * 101 + index + size) & 0xFF for index in range(size)
                )
                offset = volume.write_with_retry(payload, timeout=2.0, total_timeout=20.0)
                with records_lock:
                    records.append((offset, payload))

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
        for thread in threads:
            thread.start()
        time.sleep(0.05)
        for target in (131072, 98304, 65536, 98304):
            try:
                volume.resize_capacity(target)
            except ShrinkUnsafe:
                pass
        with self.assertRaises(ShrinkUnsafe):
            volume.resize_capacity(volume.status().used - 1)
        stop.set()
        for thread in threads:
            thread.join(5)
            self.assertFalse(thread.is_alive())

        self.assertEqual(len(records), 160)
        for offset, payload in records:
            self.assertEqual(volume.read(offset, len(payload)), payload)
        snapshot = volume.status()
        self.assertGreaterEqual(snapshot.capacity, snapshot.used)
        self.assertEqual(snapshot.capacity, 98304)
        self.assertEqual(snapshot.write_errors, 0)
        self.assertEqual(snapshot.capacity_mismatches, 0)
        volume.close()


class WriteTimeoutTests(unittest.TestCase):
    def test_oversized_write_fails_bounded_and_does_not_count_io_error(self):
        volume = OnlineCapacityVolume.in_memory(16)
        started = time.monotonic()
        with self.assertRaises(CapacityExceeded):
            volume.write(b"x" * 32, timeout=0.02)
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        self.assertEqual(volume.status().write_errors, 0)
        volume.close()

    def test_full_volume_wait_is_unblocked_by_expansion(self):
        volume = OnlineCapacityVolume.in_memory(16, write_timeout=2.0)
        volume.write(b"0123456789abcdef")
        result = {}

        def waiting_write():
            try:
                result["offset"] = volume.write(b"NEW", timeout=2.0)
            except BaseException as exc:  # noqa: BLE001 - captured for assertion
                result["error"] = exc

        thread = threading.Thread(target=waiting_write)
        thread.start()
        time.sleep(0.05)
        volume.resize_capacity(64)
        thread.join(2.0)

        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", result)
        self.assertEqual(result["offset"], 16)
        self.assertEqual(volume.read(16, 3), b"NEW")
        self.assertEqual(volume.status().write_errors, 0)
        volume.close()

    def test_infinite_timeout_is_rejected(self):
        volume = OnlineCapacityVolume.in_memory(16)
        with self.assertRaises(ValueError):
            volume.write(b"x", timeout=float("inf"))
        with self.assertRaises(ValueError):
            volume.resize_capacity(32, timeout=float("inf"))
        volume.close()


class FileBackendTests(unittest.TestCase):
    def test_file_capacity_matches_truncate_and_survives_reopen(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "online-volume.bin"
            payload = b"persistent-capacity-record" * 6
            with OnlineCapacityVolume(FileBackend(path, 4096)) as volume:
                offset = volume.write(payload)
                volume.resize_capacity(8192)
                volume.resize_capacity(512)
                self.assertEqual(path.stat().st_size, 512)
                self.assertEqual(volume.read(offset, len(payload)), payload)

            with FileBackend(path) as backend:
                self.assertEqual(backend.capacity(), 512)
                self.assertEqual(backend.read_at(offset, len(payload)), payload)


if __name__ == "__main__":
    unittest.main()
