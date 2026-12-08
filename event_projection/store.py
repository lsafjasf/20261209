"""Durable, idempotent event log and projection version metadata.

Two tables make up the durable state:

``events``
    The append-only source of truth. ``event_id`` is the natural idempotency
    key: re-delivering the same event never inserts a second row, so a
    projection rebuilt from this log cannot double-count.

``projection_versions``
    One row per built version. Only the row with ``status='active'`` is
    visible to readers; ``building`` rows are invisible and ``failed`` rows
    are abandoned without ever being read.
"""

from __future__ import annotations

import sqlite3

SCHEMA_VERSION = 1


def connect(path: str, *, readonly: bool = False) -> sqlite3.Connection:
    """Open a SQLite connection tuned for concurrent readers + one writer."""
    if readonly:
        uri = f"file:{path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=30.0)
    else:
        # Autocommit + explicit transactions: a long-lived writer connection
        # must not hold a stale WAL read snapshot across another connection's
        # commits, otherwise a rebuild would project an outdated event log.
        conn = sqlite3.connect(path, timeout=30.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
    conn.row_factory = sqlite3.Row
    return conn


def schema_version() -> int:
    return SCHEMA_VERSION


class EventStore:
    """Write-side facade over the idempotent event log."""

    def __init__(self, path: str, conn: sqlite3.Connection | None = None):
        self.path = path
        self.conn = conn or connect(path)
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS events (
                seq      INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                key      TEXT NOT NULL,
                delta    INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS events_by_seq ON events(seq);

            CREATE TABLE IF NOT EXISTS projection_versions (
                version_id  INTEGER PRIMARY KEY AUTOINCREMENT,
                status      TEXT NOT NULL
                    CHECK (status IN ('building', 'active', 'retired', 'failed')),
                high_water  INTEGER NOT NULL,
                created_at  REAL NOT NULL,
                finished_at REAL
            );
            """
        )
        self.conn.commit()
        self._recover_stale_builds()

    def _recover_stale_builds(self) -> None:
        """Mark interrupted builds as failed.

        A crash leaves rows stuck in ``building``. They never became active,
        so marking them failed cannot disturb the serving view; their shadow
        tables are dropped by :class:`RebuildCoordinator` on the next run.
        """
        self.conn.execute(
            "UPDATE projection_versions SET status='failed', finished_at=julianday('now') "
            "WHERE status='building'"
        )
        self.conn.commit()

    def append(self, event_id: str, key: str, delta: int) -> bool:
        """Append one event. Returns False if the event_id was already seen."""
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO events(event_id, key, delta) VALUES (?, ?, ?)",
            (event_id, key, delta),
        )
        self.conn.commit()
        return cur.rowcount == 1

    def append_many(self, rows) -> int:
        """Append many ``(event_id, key, delta)`` tuples in one transaction."""
        inserted = 0
        self.conn.execute("BEGIN IMMEDIATE")
        for event_id, key, delta in rows:
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO events(event_id, key, delta) VALUES (?, ?, ?)",
                (event_id, key, delta),
            )
            inserted += cur.rowcount
        self.conn.commit()
        return inserted

    def high_water_mark(self) -> int:
        return self.conn.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]

    def total_events(self) -> int:
        return self.conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]

    def close(self) -> None:
        self.conn.close()
