"""Shadow rebuild, atomic cutover and pinned reads for the projection.

Visibility model
----------------
Each projection materialization lives in its own immutable table
``counts_v<version_id>``. A reader opens against the currently active
version and keeps reading that exact table for the life of the view, even
while a rebuild writes a brand-new shadow table. The swap is one
transaction: the old active row goes ``retired`` and the shadow row goes
``active``. Readers never see a mixed new/old state and never open a
half-written table.

Failure model
-------------
A failed or interrupted rebuild only ever touches its own shadow table and
its own ``building`` row. The previous active version is not mutated, so a
failed rebuild cannot corrupt the serving view. Retired tables are dropped
only after no view still references them.
"""

from __future__ import annotations

import sqlite3
import time

from .store import EventStore, connect


class RebuildError(RuntimeError):
    """Raised when a rebuild cannot complete; the old view stays intact."""


def counts_table(version_id: int) -> str:
    # version_id comes from an INTEGER PRIMARY KEY, so this stays injection-safe.
    return f"counts_v{int(version_id)}"


class ReaderView:
    """A read handle pinned to one immutable projection version."""

    def __init__(self, path: str, version_id: int):
        self.path = path
        self.version_id = version_id
        self._table = counts_table(version_id)
        self._conn = connect(path, readonly=True)

    def count_for(self, key: str) -> int:
        row = self._conn.execute(
            f"SELECT total FROM {self._table} WHERE key = ?", (key,)
        ).fetchone()
        return int(row[0]) if row else 0

    def all_counts(self) -> dict[str, int]:
        return {
            row["key"]: int(row["total"])
            for row in self._conn.execute(f"SELECT key, total FROM {self._table}")
        }

    def grand_total(self) -> int:
        return int(
            self._conn.execute(f"SELECT COALESCE(SUM(total), 0) FROM {self._table}")
            .fetchone()[0]
        )

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "ReaderView":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class RebuildCoordinator:
    """Owns the projection lifecycle against one database file."""

    def __init__(self, path: str, *, batch_size: int = 10_000,
                 keep_versions: int = 1):
        self.path = path
        self.store = EventStore(path)
        self.batch_size = batch_size
        self.keep_versions = keep_versions
        self._pinned: set[int] = set()

    # -- version metadata -------------------------------------------------

    def active_version(self) -> int | None:
        row = self.store.conn.execute(
            "SELECT version_id FROM projection_versions WHERE status='active'"
        ).fetchone()
        return int(row[0]) if row else None

    def open_reader(self) -> ReaderView:
        """Pin a reader to the active version for its whole lifetime."""
        version_id = self.active_version()
        if version_id is None:
            raise RebuildError("no active projection; run rebuild() first")
        self._pinned.add(version_id)
        return ReaderView(self.path, version_id)

    def release_reader(self, view: ReaderView) -> None:
        self._pinned.discard(view.version_id)
        view.close()

    def _begin_build(self, high_water: int) -> int:
        conn = self.store.conn
        conn.execute("BEGIN IMMEDIATE")
        cur = self.store.conn.execute(
            "INSERT INTO projection_versions(status, high_water, created_at) "
            "VALUES ('building', ?, julianday('now'))",
            (high_water,),
        )
        version_id = int(cur.lastrowid)
        conn.execute(
            f"CREATE TABLE {counts_table(version_id)} ("
            "key TEXT PRIMARY KEY, total INTEGER NOT NULL)"
        )
        conn.commit()
        return version_id

    def _replay_batch(self, table: str, after_seq: int, limit: int) -> int:
        """Aggregate one event window into the shadow table set-based.

        The window is cut on the immutable ``seq`` boundary *before*
        aggregation, so a key spanning two batches can never be split and
        counted twice. Each batch is one transaction: a crash rolls it back
        and restarting from the last committed boundary replays whole
        batches. The ``ON CONFLICT`` upsert additionally makes retries of the
        same boundary idempotent.
        """
        conn = self.store.conn
        conn.execute("BEGIN IMMEDIATE")
        boundary = conn.execute(
            "SELECT seq FROM events WHERE seq > ? ORDER BY seq LIMIT 1 OFFSET ?",
            (after_seq, limit - 1),
        ).fetchone()
        if boundary is None:
            next_seq = conn.execute(
                "SELECT COALESCE(MAX(seq), ?) FROM events", (after_seq,)
            ).fetchone()[0]
            end_seq = int(next_seq)
        else:
            end_seq = int(boundary[0])
        conn.execute(
            f"""
            INSERT INTO {table}(key, total)
            SELECT key, SUM(delta)
            FROM events
            WHERE seq > ? AND seq <= ?
            GROUP BY key
            ON CONFLICT(key) DO UPDATE SET total = total + excluded.total
            """,
            (after_seq, end_seq),
        )
        conn.commit()
        return end_seq

    def _verify_shadow(self, version_id: int, high_water: int) -> None:
        """Refuse to cut over a projection that does not match the log."""
        table = counts_table(version_id)
        conn = self.store.conn
        event_total = conn.execute(
            "SELECT COALESCE(SUM(delta), 0), COUNT(*) FROM events WHERE seq <= ?",
            (high_water,),
        ).fetchone()
        shadow_total = conn.execute(
            f"SELECT COALESCE(SUM(total), 0), COUNT(*) FROM {table}"
        ).fetchone()
        if int(event_total[0]) != int(shadow_total[0]):
            raise RebuildError("shadow grand total disagrees with event log")
        if int(event_total[1]) != self.store.total_events():
            raise RebuildError("rebuild window does not cover the full event log")

    def _swap(self, version_id: int, high_water: int) -> int | None:
        """Flip active to the new version in a single atomic transaction."""
        conn = self.store.conn
        previous = self.active_version()
        conn.execute("BEGIN IMMEDIATE")
        try:
            if previous is not None:
                conn.execute(
                    "UPDATE projection_versions SET status='retired', "
                    "finished_at=julianday('now') WHERE version_id=?",
                    (previous,),
                )
            conn.execute(
                "UPDATE projection_versions SET status='active', "
                "finished_at=julianday('now') WHERE version_id=?",
                (version_id,),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return previous

    def rebuild(self, *, progress=None) -> int:
        """Rebuild the projection into a shadow table and atomically cut over.

        Returns the new active version id. On any failure the build is marked
        failed and its shadow table dropped; the previously active version is
        untouched and keeps serving reads.
        """
        high_water = self.store.high_water_mark()
        version_id = self._begin_build(high_water)
        table = counts_table(version_id)
        consumed = 0
        try:
            while consumed < high_water:
                consumed = self._replay_batch(table, consumed, self.batch_size)
                if progress is not None:
                    progress(min(consumed, high_water), high_water)
            self._verify_shadow(version_id, high_water)
            self._swap(version_id, high_water)
        except Exception as exc:
            self._fail_build(version_id)
            raise RebuildError(f"rebuild of v{version_id} failed: {exc}") from exc
        self.cleanup_old_versions()
        return version_id

    def _fail_build(self, version_id: int) -> None:
        conn = self.store.conn
        conn.rollback()
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE projection_versions SET status='failed', "
            "finished_at=julianday('now') WHERE version_id=?",
            (version_id,),
        )
        conn.execute(f"DROP TABLE IF EXISTS {counts_table(version_id)}")
        conn.commit()

    def cleanup_old_versions(self) -> None:
        """Drop retired/failed tables that no live reader references.

        The newest ``keep_versions`` retired versions are retained as an
        instant rollback path; anything older, plus every failed build, is
        reclaimed. Pinned versions are always protected.
        """
        conn = self.store.conn
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            "SELECT version_id, status FROM projection_versions "
            "WHERE status IN ('retired', 'failed') ORDER BY version_id DESC"
        ).fetchall()
        retained_retired = 0
        for row in rows:
            vid = int(row["version_id"])
            if vid in self._pinned:
                continue
            if row["status"] == "retired" and retained_retired < self.keep_versions:
                retained_retired += 1
                continue
            conn.execute(f"DROP TABLE IF EXISTS {counts_table(vid)}")
            conn.execute(
                "DELETE FROM projection_versions WHERE version_id=?", (vid,)
            )
        conn.commit()

    def close(self) -> None:
        self.store.close()
