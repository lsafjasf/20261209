import os
import tempfile
import unittest

from index_rebuild import DataEngine, RebuildError, RebuildManager, RebuildState
from index_rebuild.journal import DeltaJournal, JournalGapError


def seed(manager, count):
    for i in range(count):
        manager.submit_write(f"k{i}", f"v{i}".encode())


class FunctionalTests(unittest.TestCase):
    def test_rebuild_preserves_baseline_and_live_writes(self):
        engine = DataEngine(shard_count=4)
        manager = RebuildManager(engine, build_delay=0.002)
        seed(manager, 200)

        manager.start_rebuild()
        updated = set()
        for i in range(200, 500):
            manager.submit_write(f"k{i}", f"v{i}".encode())
            if i % 50 == 0:
                manager.submit_write(f"k{i-1}", b"updated")
                updated.add(i - 1)
        state = manager.wait_until_done(timeout=30)

        self.assertEqual(state, RebuildState.ACTIVE)
        for i in range(500):
            expected = b"updated" if i in updated else f"v{i}".encode()
            self.assertEqual(manager.read(f"k{i}"), expected)

    def test_deletes_are_indexed(self):
        engine = DataEngine(shard_count=2)
        manager = RebuildManager(engine)
        seed(manager, 50)
        manager.start_rebuild()
        for i in range(0, 50, 3):
            manager.submit_write(f"k{i}", None)
        state = manager.wait_until_done(timeout=30)
        self.assertEqual(state, RebuildState.ACTIVE)
        for i in range(50):
            if i % 3 == 0:
                self.assertIsNone(manager.read(f"k{i}"))
            else:
                self.assertEqual(manager.read(f"k{i}"), f"v{i}".encode())

    def test_failed_rebuild_keeps_old_index_serving(self):
        engine = DataEngine(shard_count=2)
        manager = RebuildManager(engine)
        seed(manager, 30)
        manager.start_rebuild()
        manager.abort_rebuild()
        state = manager.wait_until_done(timeout=30)
        self.assertEqual(state, RebuildState.ABORTED)
        self.assertIsNotNone(manager.worker_error)
        for i in range(30):
            self.assertEqual(manager.read(f"k{i}"), f"v{i}".encode())
        # Writes keep landing after the aborted rebuild.
        manager.submit_write("k99", b"alive")
        self.assertEqual(manager.read("k99"), b"alive")

    def test_journal_rejects_sequence_gaps(self):
        from index_rebuild.engine import Record
        journal = DeltaJournal()
        journal.append(Record(seq=1, key="a", value=b"1"))
        with self.assertRaises(JournalGapError):
            journal.append(Record(seq=3, key="b", value=b"3"))

    def test_journal_persists_records_to_disk(self):
        from index_rebuild.engine import Record
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "delta.log")
            journal = DeltaJournal(path)
            journal.append(Record(seq=1, key="a", value=b"hello"))
            journal.close()
            self.assertGreater(os.path.getsize(path), 0)

    def test_rebuild_without_concurrent_writes(self):
        engine = DataEngine(shard_count=3)
        manager = RebuildManager(engine, build_delay=0.001)
        seed(manager, 100)
        manager.start_rebuild()
        state = manager.wait_until_done(timeout=30)
        self.assertEqual(state, RebuildState.ACTIVE)
        for i in range(100):
            self.assertEqual(manager.read(f"k{i}"), f"v{i}".encode())

    def test_integrity_failure_aborts_and_keeps_old_index(self):
        engine = DataEngine(shard_count=2)
        manager = RebuildManager(engine)
        seed(manager, 20)
        manager.start_rebuild()
        manager.wait_until_done(timeout=30)

        # Second rebuild: inject an unindexed record right after the snapshot
        # of its shard. The cut-over verification must refuse the swap.
        target_shard = engine.shard_for("k5")

        def hook(shard_index, active_manager):
            shard = engine._shards[shard_index]
            if shard is target_shard:
                with shard.lock:
                    shard.data["phantom-key"] = b"not-indexed"

        hooked = RebuildManager(
            engine, build_delay=0.0, snapshot_hook=hook
        )
        hooked.old_index = manager.old_index
        hooked._serving = manager.old_index
        hooked.start_rebuild()
        state = hooked.wait_until_done(timeout=30)
        self.assertEqual(state, RebuildState.ABORTED)
        self.assertIsInstance(hooked.worker_error, RebuildError)
        # The still-serving index must return the true engine value.
        self.assertEqual(hooked.read("k5"), b"v5")
        # Service continues normally after the aborted rebuild.
        hooked.submit_write("k20", b"fresh")
        self.assertEqual(hooked.read("k20"), b"fresh")


if __name__ == "__main__":
    unittest.main()
