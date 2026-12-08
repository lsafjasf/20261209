"""SQLite 持久化存储：任务租约、围栏令牌与副作用幂等账本。

并发模型：

- 每个工作线程持有独占的 SQLite 连接（连接是有状态句柄，禁止跨线程
  共享，否则会出现 ``InterfaceError`` 与状态错乱）；
- 所有状态转移在单个 ``BEGIN IMMEDIATE`` 事务内完成，写事务由 SQLite
  在数据库层串行化，配合 ``busy_timeout`` 等待锁；
- WAL 模式下读不阻塞写；进程被 ``SIGKILL`` 后未提交事务自动回滚，
  已提交的租约与副作用记录完整保留；
- ``rowcount`` 条件更新（CAS）保证失权 epoch 的一切写入都被拒绝。
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional

from .errors import FenceViolation

# 任务状态
PENDING = "pending"      # 待领取
LEASED = "leased"        # 已被某进程领取，租约有效或待过期
SUCCEEDED = "succeeded"
FAILED = "failed"        # 达到最大重试次数后的终态（死信）

DEFAULT_MAX_ATTEMPTS = 5


@dataclass(frozen=True)
class Lease:
    """一次领取的结果。epoch 即围栏令牌，全局单调递增。"""

    task_id: str
    payload: bytes
    epoch: int
    attempt: int
    lease_expires_ms: int


class Store:
    def __init__(
        self,
        db_path: str,
        *,
        clock_ms: Optional[Callable[[], int]] = None,
        busy_timeout_ms: int = 5000,
    ) -> None:
        self.db_path = db_path
        self.clock_ms = clock_ms or (lambda: int(time.time() * 1000))
        self._busy_timeout_ms = busy_timeout_ms
        self._local = threading.local()
        self._all_conns: list[sqlite3.Connection] = []
        self._conns_lock = threading.Lock()
        # 记录每个连接归属的线程，线程退出时由其自身关闭，杜绝跨线程关闭。
        self._conn_owner: dict[sqlite3.Connection, int] = {}
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        init_conn = self._new_connection()
        self._init_schema(init_conn)
        # schema 连接不放入 thread-local：各工作线程首次访问时惰性建连，
        # 杜绝跨线程复用连接。
        with self._conns_lock:
            self._all_conns.remove(init_conn)
        init_conn.close()

    def _new_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={int(self._busy_timeout_ms)}")
        conn.execute("PRAGMA journal_mode=WAL")
        # NORMAL 同步在 WAL 模式下断电安全且更快；进程被 kill 不影响已提交事务。
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        # 限制 WAL 辅助内存与页缓存占用，控制内存上限。
        conn.execute("PRAGMA wal_autocheckpoint=1000")
        conn.execute("PRAGMA cache_size=-16000")  # 约 16 MB 页缓存
        with self._conns_lock:
            self._all_conns.append(conn)
            self._conn_owner[conn] = threading.get_ident()
        return conn

    @property
    def _c(self) -> sqlite3.Connection:
        """当前线程独占的连接，惰性创建。"""
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = self._new_connection()
            self._local.conn = conn
            # 线程本地连接随线程生命周期关闭：daemon 工作线程结束时自动
            # 回收，避免依赖 GC 产生 ResourceWarning 与句柄滞留。
            self._local.cleaner = threading._register_atexit(  # type: ignore[attr-defined]
                self._close_owned_connections
            )
        return conn

    def _close_owned_connections(self) -> None:
        """仅关闭归属当前线程的连接（SQLite 禁止跨线程关闭连接）。"""
        ident = threading.get_ident()
        with self._conns_lock:
            mine = [
                conn
                for conn in list(self._all_conns)
                if self._conn_owner.get(conn) == ident
            ]
            for conn in mine:
                self._all_conns.remove(conn)
                self._conn_owner.pop(conn, None)
        for conn in mine:
            try:
                conn.close()
            except sqlite3.Error:
                pass

    def close(self) -> None:
        """关闭当前线程连接；其余线程连接由各自退出钩子关闭。"""
        current = getattr(self._local, "conn", None)
        if current is not None:
            try:
                current.execute("PRAGMA wal_checkpoint(PASSIVE)")
            except sqlite3.Error:
                pass
            with self._conns_lock:
                if current in self._all_conns:
                    self._all_conns.remove(current)
                    self._conn_owner.pop(current, None)
            current.close()
            self._local.conn = None

    def _init_schema(self, conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                payload BLOB NOT NULL,
                status TEXT NOT NULL,
                owner_id TEXT,
                epoch INTEGER NOT NULL DEFAULT 0,
                attempt INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 5,
                lease_expires_ms INTEGER NOT NULL DEFAULT 0,
                not_before_ms INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tasks_dispatch
                ON tasks (not_before_ms, lease_expires_ms);

            CREATE TABLE IF NOT EXISTS effects (
                task_id TEXT NOT NULL,
                idem_key TEXT NOT NULL,
                epoch INTEGER NOT NULL,
                result BLOB,
                created_ms INTEGER NOT NULL,
                PRIMARY KEY (task_id, idem_key)
            ) WITHOUT ROWID;

            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES('fence_epoch', 0)"
        )

    # ------------------------------------------------------------------ enqueue

    def enqueue(
        self,
        task_id: str,
        payload: bytes,
        *,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        not_before_ms: Optional[int] = None,
    ) -> None:
        now = self.clock_ms()
        self._c.execute(
            "INSERT INTO tasks(id, payload, status, attempt, max_attempts, "
            "not_before_ms, created_ms, updated_ms) "
            "VALUES (?, ?, ?, 0, ?, ?, ?, ?)",
            (
                task_id,
                sqlite3.Binary(payload),
                PENDING,
                max_attempts,
                now if not_before_ms is None else not_before_ms,
                now,
                now,
            ),
        )

    # -------------------------------------------------------------------- claim

    _DISPATCH_WHERE = (
        "not_before_ms <= ? AND ( "
        "  (status = ? AND lease_expires_ms < ?) OR status = ?) "
    )

    def claim(self, owner_id: str, lease_ms: int) -> Optional[Lease]:
        """原子领取一个可执行任务。

        优先接管租约已过期的任务，其次领取新任务；新任务可因此短暂
        延后，但接管路径不会绕过任何失权校验。
        """
        conn = self._c
        now = self.clock_ms()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT id FROM tasks WHERE "
                + self._DISPATCH_WHERE
                + "ORDER BY (status = ?) DESC, lease_expires_ms ASC, created_ms ASC "
                "LIMIT 1",
                (now, LEASED, now, PENDING, LEASED),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            task_id = row["id"]
            epoch = conn.execute(
                "UPDATE meta SET value = value + 1 WHERE key = 'fence_epoch' "
                "RETURNING value"
            ).fetchone()["value"]
            expires = now + lease_ms
            updated = conn.execute(
                "UPDATE tasks SET status = ?, owner_id = ?, epoch = ?, "
                "attempt = attempt + 1, lease_expires_ms = ?, "
                "last_error = NULL, updated_ms = ? "
                "WHERE id = ? AND " + self._DISPATCH_WHERE,
                (
                    LEASED, owner_id, epoch, expires, now, task_id,
                    now, LEASED, now, PENDING,
                ),
            )
            if updated.rowcount != 1:  # pragma: no cover - 行锁内不应发生
                conn.execute("ROLLBACK")
                return None
            data = conn.execute(
                "SELECT id, payload, epoch, attempt, lease_expires_ms "
                "FROM tasks WHERE id = ?",
                (task_id,),
            ).fetchone()
            conn.execute("COMMIT")
            return Lease(
                task_id=data["id"],
                payload=bytes(data["payload"]),
                epoch=data["epoch"],
                attempt=data["attempt"],
                lease_expires_ms=data["lease_expires_ms"],
            )
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    # ------------------------------------------------------------------- renew

    def renew(self, task_id: str, epoch: int, lease_ms: int) -> bool:
        """心跳续租。仅当 epoch 仍归本进程所有时成功，否则返回 False。"""
        now = self.clock_ms()
        cur = self._c.execute(
            "UPDATE tasks SET lease_expires_ms = ?, updated_ms = ? "
            "WHERE id = ? AND epoch = ? AND status = ?",
            (now + lease_ms, now, task_id, epoch, LEASED),
        )
        return cur.rowcount == 1

    def owns(self, task_id: str, epoch: int) -> bool:
        """显式失权校验：该 epoch 是否仍持有有效租约。"""
        now = self.clock_ms()
        row = self._c.execute(
            "SELECT 1 FROM tasks WHERE id = ? AND epoch = ? AND status = ? "
            "AND lease_expires_ms > ?",
            (task_id, epoch, LEASED, now),
        ).fetchone()
        return row is not None

    # ------------------------------------------------------------------ effects

    def get_effect(self, task_id: str, idem_key: str) -> Optional[sqlite3.Row]:
        return self._c.execute(
            "SELECT epoch, result FROM effects WHERE task_id = ? AND idem_key = ?",
            (task_id, idem_key),
        ).fetchone()

    def commit_effect(
        self,
        task_id: str,
        epoch: int,
        idem_key: str,
        result: Optional[bytes] = None,
    ) -> bool:
        """带围栏校验的副作用落账。

        提交前必须仍持有该 epoch 的有效租约，否则抛
        :class:`FenceViolation` —— 失权进程的副作用永远无法落库。
        同一幂等键重复提交返回 False，保证副作用只生效一次。
        """
        conn = self._c
        now = self.clock_ms()
        conn.execute("BEGIN IMMEDIATE")
        try:
            owned = conn.execute(
                "SELECT 1 FROM tasks WHERE id = ? AND epoch = ? AND status = ? "
                "AND lease_expires_ms > ?",
                (task_id, epoch, LEASED, now),
            ).fetchone()
            if owned is None:
                conn.execute("ROLLBACK")
                raise FenceViolation(
                    f"epoch {epoch} no longer owns task {task_id}"
                )
            existing = conn.execute(
                "SELECT 1 FROM effects WHERE task_id = ? AND idem_key = ?",
                (task_id, idem_key),
            ).fetchone()
            if existing is not None:
                conn.execute("COMMIT")
                return False
            conn.execute(
                "INSERT INTO effects(task_id, idem_key, epoch, result, created_ms) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    task_id,
                    idem_key,
                    epoch,
                    None if result is None else sqlite3.Binary(result),
                    now,
                ),
            )
            conn.execute("COMMIT")
            return True
        except BaseException:
            # FenceViolation 已自行 ROLLBACK；其余异常统一兜底回滚。
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def effect_count(self) -> int:
        return self._c.execute(
            "SELECT COUNT(*) AS n FROM effects"
        ).fetchone()["n"]

    # ------------------------------------------------------------- task outcomes

    def complete(self, task_id: str, epoch: int) -> bool:
        """标记成功。仅当前 epoch 的持有者可完成；失权写入被忽略。"""
        now = self.clock_ms()
        cur = self._c.execute(
            "UPDATE tasks SET status = ?, updated_ms = ? "
            "WHERE id = ? AND epoch = ? AND status = ?",
            (SUCCEEDED, now, task_id, epoch, LEASED),
        )
        return cur.rowcount == 1

    def fail(
        self,
        task_id: str,
        epoch: int,
        error: str,
        retry_backoff_ms: int,
    ) -> Optional[str]:
        """记录失败。未超次数则退避后回到待领取，否则进死信。返回新状态。"""
        conn = self._c
        now = self.clock_ms()
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT attempt, max_attempts FROM tasks "
                "WHERE id = ? AND epoch = ? AND status = ?",
                (task_id, epoch, LEASED),
            ).fetchone()
            if row is None:
                conn.execute("ROLLBACK")
                return None
            if row["attempt"] >= row["max_attempts"]:
                conn.execute(
                    "UPDATE tasks SET status = ?, last_error = ?, updated_ms = ? "
                    "WHERE id = ? AND epoch = ?",
                    (FAILED, error[:2000], now, task_id, epoch),
                )
                new_status = FAILED
            else:
                conn.execute(
                    "UPDATE tasks SET status = ?, last_error = ?, "
                    "not_before_ms = ?, lease_expires_ms = 0, updated_ms = ? "
                    "WHERE id = ? AND epoch = ?",
                    (
                        PENDING, error[:2000], now + retry_backoff_ms, now,
                        task_id, epoch,
                    ),
                )
                new_status = PENDING
            conn.execute("COMMIT")
            return new_status
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    # -------------------------------------------------------------------- stats

    def stats(self) -> dict:
        rows = self._c.execute(
            "SELECT status, COUNT(*) AS n FROM tasks GROUP BY status"
        ).fetchall()
        by_status = {row["status"]: row["n"] for row in rows}
        # 固定输出全部已知状态，零计数也显式给出，便于外部断言。
        for status in (PENDING, LEASED, SUCCEEDED, FAILED):
            by_status.setdefault(status, 0)
        epoch = self._c.execute(
            "SELECT value FROM meta WHERE key = 'fence_epoch'"
        ).fetchone()["value"]
        return {
            "tasks": by_status,
            "effects": self.effect_count(),
            "fence_epoch": epoch,
            "total": sum(by_status.values()),
        }

    def list_stuck(self, now_ms: Optional[int] = None):
        now = self.clock_ms() if now_ms is None else now_ms
        return self._c.execute(
            "SELECT id, owner_id, epoch, lease_expires_ms FROM tasks "
            "WHERE status = ? AND lease_expires_ms < ? ORDER BY lease_expires_ms",
            (LEASED, now),
        ).fetchall()

    def checkpoint(self) -> None:
        """定期被动 checkpoint，防止 WAL 无限增长。"""
        self._c.execute("PRAGMA wal_checkpoint(PASSIVE)")
