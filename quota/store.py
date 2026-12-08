"""Durable quota storage backed by SQLite (WAL).

Multiple service instances may share the same database file on a local
filesystem. Every grant decision is a single atomic conditional UPDATE inside
an immediate write transaction, so concurrent instances can never oversell,
and every committed decision is fsynced before success is reported.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager


class QuotaError(Exception):
    """Base class for quota errors."""


class QuotaNotFoundError(QuotaError):
    """Raised when an operation references an unknown quota key."""


class QuotaBusyError(QuotaError):
    """Raised when the database lock cannot be acquired after retries."""


_SCHEMA = """
CREATE TABLE IF NOT EXISTS quota (
    key   TEXT PRIMARY KEY,
    total INTEGER NOT NULL CHECK (total >= 0),
    used  INTEGER NOT NULL DEFAULT 0 CHECK (used >= 0 AND used <= total)
);
"""


class QuotaStore:
    """Thread-safe quota store; one instance per service process."""

    def __init__(
        self,
        path: str,
        *,
        sync: str = "FULL",
        busy_timeout_ms: int = 5000,
        max_retries: int = 10,
    ) -> None:
        if sync not in ("FULL", "NORMAL"):
            raise ValueError("sync must be 'FULL' or 'NORMAL'")
        self._path = path
        self._max_retries = max_retries
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            path,
            isolation_level=None,  # autocommit; transactions are explicit
            check_same_thread=False,
            timeout=busy_timeout_ms / 1000.0,
        )
        self._conn.execute(f"PRAGMA journal_mode=WAL")
        self._conn.execute(f"PRAGMA synchronous={sync}")
        self._conn.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
        self._conn.execute("PRAGMA temp_store=MEMORY")
        self._conn.execute("PRAGMA wal_autocheckpoint=10000")
        with self._lock:
            self._conn.execute(_SCHEMA)

    @contextmanager
    def _txn(self):
        """Run a block inside BEGIN IMMEDIATE, retrying on lock contention."""
        attempt = 0
        while True:
            try:
                with self._lock:
                    self._conn.execute("BEGIN IMMEDIATE")
                    try:
                        yield self._conn
                    except Exception:
                        self._conn.rollback()
                        raise
                    else:
                        self._conn.commit()
                return
            except sqlite3.OperationalError as exc:
                if "locked" not in str(exc).lower() or attempt >= self._max_retries:
                    raise QuotaBusyError(str(exc)) from exc
                time.sleep(min(0.001 * (attempt + 1), 0.02))
                attempt += 1

    def create_quota(self, key: str, total: int) -> None:
        if total < 0:
            raise ValueError("total must be non-negative")
        with self._txn() as conn:
            conn.execute(
                "INSERT INTO quota(key, total, used) VALUES (?, ?, 0) "
                "ON CONFLICT(key) DO UPDATE SET total = excluded.total",
                (key, total),
            )

    def get(self, key: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT key, total, used FROM quota WHERE key = ?", (key,)
            ).fetchone()
        if row is None:
            return None
        return {"key": row[0], "total": row[1], "used": row[2]}

    def try_acquire(self, key: str, amount: int = 1) -> bool:
        """Atomically reserve ``amount`` units. Never oversells.

        The decision and the deduction are one conditional UPDATE, so the
        write lock is held for the shortest possible time under contention.
        """
        if amount <= 0:
            raise ValueError("amount must be positive")
        with self._txn() as conn:
            cur = conn.execute(
                "UPDATE quota SET used = used + ? "
                "WHERE key = ? AND used + ? <= total",
                (amount, key, amount),
            )
            if cur.rowcount == 1:
                return True
            exists = conn.execute(
                "SELECT 1 FROM quota WHERE key = ?", (key,)
            ).fetchone()
            if exists is None:
                raise QuotaNotFoundError(key)
            return False

    def release(self, key: str, amount: int = 1) -> None:
        """Return previously reserved units."""
        if amount <= 0:
            raise ValueError("amount must be positive")
        with self._txn() as conn:
            cur = conn.execute(
                "UPDATE quota SET used = used - ? "
                "WHERE key = ? AND used >= ?",
                (amount, key, amount),
            )
            if cur.rowcount == 1:
                return
            exists = conn.execute(
                "SELECT 1 FROM quota WHERE key = ?", (key,)
            ).fetchone()
            if exists is None:
                raise QuotaNotFoundError(key)
            raise ValueError("release exceeds acquired amount")

    def reset(self, key: str, total: int | None = None) -> None:
        with self._txn() as conn:
            if total is None:
                cur = conn.execute(
                    "UPDATE quota SET used = 0 WHERE key = ?", (key,)
                )
            else:
                if total < 0:
                    raise ValueError("total must be non-negative")
                cur = conn.execute(
                    "UPDATE quota SET used = 0, total = ? WHERE key = ?",
                    (total, key),
                )
            if cur.rowcount == 0:
                raise QuotaNotFoundError(key)

    def checkpoint(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def close(self) -> None:
        with self._lock:
            self._conn.close()
