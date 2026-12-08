from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest

from event_projection import EventStore, ReaderView, RebuildCoordinator, RebuildError
from event_projection.rebuild import counts_table


class ProjectionTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "events.db")
        self.store = EventStore(self.db_path)
        self.coord = RebuildCoordinator(self.db_path, batch_size=128)

    def tearDown(self) -> None:
        self.coord.close()
        self.store.close()
        self.tmp.cleanup()

    def seed(self, n: int, *, distinct_keys: int = 10, offset: int = 0) -> None:
        rows = [
            (f"evt-{i + offset}", f"key-{i % distinct_keys}", 1)
            for i in range(n)
        ]
        self.store.append_many(rows)


class TestIdempotency(ProjectionTestBase):
    def test_duplicate_event_ids_insert_once(self) -> None:
        self.assertTrue(self.store.append("e1", "k", 1))
        self.assertFalse(self.store.append("e1", "k", 1))
        self.assertEqual(self.store.total_events(), 1)

    def test_rebuild_never_double_counts(self) -> None:
        self.seed(1_000)
        v1 = self.coord.rebuild()
        with self.coord.open_reader() as view:
            self.assertEqual(view.grand_total(), 1_000)
            self.assertEqual(view.count_for("key-0"), 100)
        v2 = self.coord.rebuild()
        self.assertNotEqual(v1, v2)
        with self.coord.open_reader() as view:
            self.assertEqual(view.grand_total(), 1_000)
            self.assertEqual(sum(view.all_counts().values()), 1_000)

    def test_repeated_rebuilds_are_stable(self) -> None:
        self.seed(500)
        self.coord.rebuild()
        first = self.coord.open_reader().all_counts()
        for _ in range(3):
            self.coord.rebuild()
            with self.coord.open_reader() as view:
                self.assertEqual(view.all_counts(), first)


class TestVersionVisibility(ProjectionTestBase):
    def test_reader_pinned_across_rebuild(self) -> None:
        self.seed(300)
        v1 = self.coord.rebuild()
        old_view = self.coord.open_reader()
        try:
            self.assertEqual(old_view.version_id, v1)
            self.assertEqual(old_view.grand_total(), 300)

            # New events with fresh ids arrive during the rebuild window.
            self.seed(300, offset=300)
            v2 = self.coord.rebuild()
            self.assertNotEqual(v1, v2)

            # The pinned reader keeps seeing a consistent old snapshot...
            self.assertEqual(old_view.version_id, v1)
            self.assertEqual(old_view.grand_total(), 300)
            # ...while a freshly opened reader sees the new version only.
            with self.coord.open_reader() as new_view:
                self.assertEqual(new_view.version_id, v2)
                self.assertEqual(new_view.grand_total(), 600)
        finally:
            self.coord.release_reader(old_view)

    def test_building_and_failed_tables_are_invisible(self) -> None:
        self.seed(100)
        self.coord.rebuild()
        active = self.coord.active_version()

        # Inject a half-built shadow row exactly like an in-flight rebuild.
        conn = self.store.conn
        cur = conn.execute(
            "INSERT INTO projection_versions(status, high_water, created_at) "
            "VALUES ('building', 100, julianday('now'))"
        )
        shadow = int(cur.lastrowid)
        conn.execute(
            f"CREATE TABLE {counts_table(shadow)}(key TEXT PRIMARY KEY, total INTEGER)"
        )
        conn.execute(
            f"INSERT INTO {counts_table(shadow)} VALUES ('key-0', 999)"
        )
        conn.commit()

        # Readers only ever resolve the single active version, never the shadow.
        with self.coord.open_reader() as view:
            self.assertEqual(view.version_id, active)
            self.assertEqual(view.count_for("key-0"), 10)


class TestConcurrentVisibility(ProjectionTestBase):
    def test_reads_stay_on_old_version_throughout_rebuild(self) -> None:
        self.seed(1_000)
        v1 = self.coord.rebuild()
        self.seed(1_000, offset=1_000)

        # Tiny batches stretch the rebuild so reads interleave with every
        # stage of shadow construction.
        self.coord.batch_size = 7
        snapshots: list[tuple[int, int]] = []
        reader = self.coord.open_reader()

        def capture(done: int, total: int) -> None:
            snapshots.append((reader.version_id, reader.grand_total()))

        try:
            v2 = self.coord.rebuild(progress=capture)
        finally:
            self.coord.release_reader(reader)

        self.assertGreater(len(snapshots), 5)
        # Every in-flight read is pinned to the complete, immutable old view:
        # never a partial mix, never a doubled count.
        self.assertTrue(all(version == v1 for version, _ in snapshots))
        self.assertTrue(all(total == 1_000 for _, total in snapshots))
        with self.coord.open_reader() as view:
            self.assertEqual(view.version_id, v2)
            self.assertEqual(view.grand_total(), 2_000)


class TestFailureSafety(ProjectionTestBase):
    def test_failed_rebuild_keeps_old_view_intact(self) -> None:
        self.seed(400)
        v1 = self.coord.rebuild()
        with self.coord.open_reader() as before:
            expected = before.all_counts()

        original = self.coord._verify_shadow

        def boom(version_id, high_water):
            raise RuntimeError("simulated verification failure")

        self.coord._verify_shadow = boom
        with self.assertRaises(RebuildError):
            self.coord.rebuild()
        self.coord._verify_shadow = original

        # Active version is unchanged and still fully queryable.
        self.assertEqual(self.coord.active_version(), v1)
        with self.coord.open_reader() as after:
            self.assertEqual(after.all_counts(), expected)

        # The failed shadow table is dropped and invisible; the metadata row is
        # kept as an audit trail until the next successful rebuild reaps it.
        failed_ids = [
            int(row[0])
            for row in self.store.conn.execute(
                "SELECT version_id FROM projection_versions WHERE status='failed'"
            )
        ]
        self.assertEqual(len(failed_ids), 1)
        shadow_exists = self.store.conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?",
            (counts_table(failed_ids[0]),),
        ).fetchone()[0]
        self.assertEqual(shadow_exists, 0)

        # A later rebuild succeeds and reaps the stale failed audit row.
        v2 = self.coord.rebuild()
        with self.coord.open_reader() as view:
            self.assertEqual(view.grand_total(), 400)
        self.assertNotEqual(v1, v2)
        remaining_failed = self.store.conn.execute(
            "SELECT COUNT(*) FROM projection_versions WHERE status='failed'"
        ).fetchone()[0]
        self.assertEqual(remaining_failed, 0)

    def test_crash_mid_rebuild_is_recoverable(self) -> None:
        self.seed(500)
        v1 = self.coord.rebuild()

        calls = {"n": 0}
        original = self.coord._replay_batch

        def crash_after_three(table, after_seq, limit):
            calls["n"] += 1
            if calls["n"] == 3:
                raise RuntimeError("simulated crash mid-batch")
            return original(table, after_seq, limit)

        self.coord._replay_batch = crash_after_three
        with self.assertRaises(RebuildError):
            self.coord.rebuild()
        self.coord._replay_batch = original

        # Simulate a process restart: a brand-new coordinator must recover.
        new_coord = RebuildCoordinator(self.db_path, batch_size=128)
        self.assertEqual(new_coord.active_version(), v1)
        v2 = new_coord.rebuild()
        with new_coord.open_reader() as view:
            self.assertEqual(view.grand_total(), 500)
        new_coord.close()


if __name__ == "__main__":
    unittest.main()
