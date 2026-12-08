"""Shared task store with lease-based handoff.

Backed by SQLite (WAL mode) so multiple instance processes can share the
queue safely. The invariants that make duplicate execution impossible:

1. A task is claimed atomically (``QUEUED`` -> ``RUNNING`` with owner +
   fencing token), so two workers can never hold the same lease.
2. Every lease has an expiry. If a worker dies hard (SIGKILL, power loss)
   without releasing, the task becomes reclaimable only after the expiry.
3. Each claim bumps a monotonic ``fencing_token``. Side effects are
   recorded in ``effects`` keyed by (task_id, step, token); the unique
   index plus an idempotency guard makes a replayed step a no-op.
4. A graceful worker releases its lease *before* exiting, so the takeover
   is immediate rather than waiting for expiry.
"""

from __future__ import annotations

import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass


class LeaseLost(RuntimeError):
    """Raised when a worker no longer owns the lease it is acting on."""


@dataclass(frozen=True)
class Task:
    id: str
    payload: str
    state: str
    owner: str | None
    fencing_token: int
    checkpoint: int
    attempts: int


class TaskStore:
    def __init__(self, path: str, lease_ttl: float, clock: "callable | None" = None) -> None:
        self._path = path
        self._lease_ttl = lease_ttl
        self._clock = clock or time.monotonic
        self._lock = threading.RLock()
        shared = path != ":memory:"
        self._db = sqlite3.connect(
            path,
            check_same_thread=False,
            timeout=30.0,
            isolation_level=None,
            uri=shared,
        )
        self._db.row_factory = sqlite3.Row
        if shared:
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA busy_timeout=30000")
        self._db.execute("PRAGMA foreign_keys=ON")
        self._create_schema()

    def _create_schema(self) -> None:
        with self._lock:
            self._db.executescript(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id            TEXT PRIMARY KEY,
                    payload       TEXT NOT NULL,
                    state         TEXT NOT NULL,
                    owner         TEXT,
                    fencing_token INTEGER NOT NULL DEFAULT 0,
                    lease_expires REAL,
                    checkpoint    INTEGER NOT NULL DEFAULT 0,
                    attempts      INTEGER NOT NULL DEFAULT 0,
                    created_at    REAL NOT NULL,
                    updated_at    REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_tasks_claim
                    ON tasks(state, lease_expires);

                CREATE TABLE IF NOT EXISTS effects (
                    task_id       TEXT NOT NULL,
                    step          INTEGER NOT NULL,
                    fencing_token INTEGER NOT NULL,
                    result        TEXT NOT NULL,
                    recorded_at   REAL NOT NULL,
                    PRIMARY KEY (task_id, step)
                );
                """
            )

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # -- enqueue ----------------------------------------------------------

    def enqueue(self, payload: str, task_id: str | None = None) -> str:
        task_id = task_id or uuid.uuid4().hex
        now = self._clock()
        with self._lock:
            self._db.execute(
                """
                INSERT INTO tasks(id, payload, state, created_at, updated_at)
                VALUES (?, ?, 'QUEUED', ?, ?)
                ON CONFLICT(id) DO NOTHING
                """,
                (task_id, payload, now, now),
            )
        return task_id

    # -- atomic claim / renew / release ----------------------------------

    def claim(self, owner: str) -> Task | None:
        """Atomically take one runnable task.

        Eligible tasks are QUEUED, or RUNNING whose lease has expired
        (crashed owner). A single conditional UPDATE makes the claim safe
        under concurrency; only the winner sees a row change.
        """
        now = self._clock()
        with self._lock:
            row = self._db.execute(
                """
                SELECT * FROM tasks
                WHERE state = 'QUEUED'
                   OR (state = 'RUNNING' AND lease_expires IS NOT NULL
                       AND lease_expires <= ?)
                ORDER BY created_at
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if row is None:
                return None
            token = row["fencing_token"] + 1
            cur = self._db.execute(
                """
                UPDATE tasks
                SET state='RUNNING', owner=?, fencing_token=?,
                    lease_expires=?, attempts=attempts+1, updated_at=?
                WHERE id=? AND fencing_token=?
                """,
                (owner, token, now + self._lease_ttl, now, row["id"], row["fencing_token"]),
            )
            if cur.rowcount != 1:
                return None
            return self._get(row["id"])

    def heartbeat(self, task_id: str, owner: str, token: int) -> None:
        """Renew a lease; fails loudly if ownership was lost."""
        now = self._clock()
        with self._lock:
            cur = self._db.execute(
                """
                UPDATE tasks
                SET lease_expires=?, updated_at=?
                WHERE id=? AND owner=? AND fencing_token=? AND state='RUNNING'
                """,
                (now + self._lease_ttl, now, task_id, owner, token),
            )
            if cur.rowcount != 1:
                raise LeaseLost(f"lease for {task_id} lost by {owner}")

    def save_checkpoint(self, task_id: str, owner: str, token: int, step: int) -> None:
        """Persist progress durably so a takeover resumes, not restarts."""
        now = self._clock()
        with self._lock:
            cur = self._db.execute(
                """
                UPDATE tasks
                SET checkpoint=?, updated_at=?
                WHERE id=? AND owner=? AND fencing_token=? AND state='RUNNING'
                """,
                (step, now, task_id, owner, token),
            )
            if cur.rowcount != 1:
                raise LeaseLost(f"cannot checkpoint {task_id}: lease lost")

    def release(self, task_id: str, owner: str, token: int) -> None:
        """Give the lease back so another instance can claim immediately."""
        now = self._clock()
        with self._lock:
            self._db.execute(
                """
                UPDATE tasks
                SET state='QUEUED', owner=NULL, lease_expires=NULL,
                    updated_at=?
                WHERE id=? AND owner=? AND fencing_token=? AND state='RUNNING'
                """,
                (now, task_id, owner, token),
            )

    def complete(self, task_id: str, owner: str, token: int) -> None:
        now = self._clock()
        with self._lock:
            cur = self._db.execute(
                """
                UPDATE tasks
                SET state='DONE', owner=NULL, lease_expires=NULL, updated_at=?
                WHERE id=? AND owner=? AND fencing_token=? AND state='RUNNING'
                """,
                (now, task_id, owner, token),
            )
            if cur.rowcount != 1:
                raise LeaseLost(f"cannot complete {task_id}: lease lost")

    # -- exactly-once side effects ---------------------------------------

    def record_effect(
        self, task_id: str, step: int, token: int, result: str
    ) -> bool:
        """Idempotently record a step's side effect.

        Returns ``True`` if this call performed the write, ``False`` if an
        earlier owner already recorded the step. A stale fencing token is
        rejected outright so a zombie worker cannot emit effects after a
        takeover.
        """
        now = self._clock()
        with self._lock:
            row = self._db.execute(
                "SELECT fencing_token FROM tasks WHERE id=?", (task_id,)
            ).fetchone()
            if row is None or row["fencing_token"] != token:
                raise LeaseLost(f"stale token {token} for {task_id}")
            cur = self._db.execute(
                """
                INSERT OR IGNORE INTO effects
                    (task_id, step, fencing_token, result, recorded_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (task_id, step, token, result, now),
            )
            return cur.rowcount == 1

    # -- introspection ----------------------------------------------------

    def get(self, task_id: str) -> Task | None:
        with self._lock:
            return self._get(task_id)

    def _get(self, task_id: str) -> Task | None:
        row = self._db.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            return None
        return Task(
            id=row["id"],
            payload=row["payload"],
            state=row["state"],
            owner=row["owner"],
            fencing_token=row["fencing_token"],
            checkpoint=row["checkpoint"],
            attempts=row["attempts"],
        )

    def effect_count(self, task_id: str) -> int:
        with self._lock:
            return self._db.execute(
                "SELECT COUNT(*) AS n FROM effects WHERE task_id=?", (task_id,)
            ).fetchone()["n"]

    def effects(self, task_id: str) -> list[tuple[int, int, str]]:
        with self._lock:
            return [
                (r["step"], r["fencing_token"], r["result"])
                for r in self._db.execute(
                    "SELECT step, fencing_token, result FROM effects "
                    "WHERE task_id=? ORDER BY step",
                    (task_id,),
                )
            ]

    def counts(self) -> dict[str, int]:
        with self._lock:
            rows = self._db.execute(
                "SELECT state, COUNT(*) AS n FROM tasks GROUP BY state"
            ).fetchall()
            return {r["state"]: r["n"] for r in rows}
