"""SQLite 索引层。

索引只是目录的缓存视图、目录才是真相。
所有写入走单一写连接、查询走只读连接 (WAL 模式)、
因此后台追平写入不会阻塞前台查询。
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from dataclasses import dataclass

SCHEMA = """
CREATE TABLE IF NOT EXISTS files (
    path    TEXT PRIMARY KEY,
    size    INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    inode   INTEGER NOT NULL,
    indexed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class Entry:
    path: str
    size: int
    mtime_ns: int
    inode: int

    @classmethod
    def from_stat(cls, path: str, st: os.stat_result) -> "Entry":
        return cls(path=path, size=st.st_size, mtime_ns=st.st_mtime_ns, inode=st.st_ino)


class Index:
    """线程安全的索引存储。写操作串行化、读操作不取锁。"""

    def __init__(self, db_path: str):
        self._db_path = db_path
        self._write_lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        with self._write_lock:
            self._conn.close()

    def _reader(self) -> sqlite3.Connection:
        # 每次查询新建只读连接、避免与写连接的任何状态耦合。
        conn = sqlite3.connect(f"file:{self._db_path}?mode=ro", uri=True)
        conn.execute("PRAGMA query_only=ON")
        return conn

    # ---- 写路径 (仅后台线程调用) ----

    def upsert_batch(self, entries: list[Entry]) -> None:
        if not entries:
            return
        now = time.time()
        rows = [(e.path, e.size, e.mtime_ns, e.inode, now) for e in entries]
        with self._write_lock:
            self._conn.executemany(
                "INSERT INTO files(path,size,mtime_ns,inode,indexed_at)"
                " VALUES(?,?,?,?,?)"
                " ON CONFLICT(path) DO UPDATE SET"
                " size=excluded.size, mtime_ns=excluded.mtime_ns,"
                " inode=excluded.inode, indexed_at=excluded.indexed_at",
                rows,
            )
            self._conn.commit()

    def delete_batch(self, paths: list[str]) -> None:
        if not paths:
            return
        with self._write_lock:
            self._conn.executemany(
                "DELETE FROM files WHERE path=?", [(p,) for p in paths]
            )
            self._conn.commit()

    # ---- 读路径 (前台查询) ----

    def get(self, path: str) -> Entry | None:
        conn = self._reader()
        try:
            row = conn.execute(
                "SELECT path,size,mtime_ns,inode FROM files WHERE path=?",
                (path,),
            ).fetchone()
        finally:
            conn.close()
        return Entry(*row) if row else None

    def search(self, prefix: str, limit: int = 100) -> list[Entry]:
        conn = self._reader()
        try:
            rows = conn.execute(
                "SELECT path,size,mtime_ns,inode FROM files"
                " WHERE path >= ? AND path < ? ORDER BY path LIMIT ?",
                (prefix, prefix + "\uffff", limit),
            ).fetchall()
        finally:
            conn.close()
        return [Entry(*r) for r in rows]

    def count(self) -> int:
        conn = self._reader()
        try:
            return conn.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        finally:
            conn.close()

    def all_paths(self) -> set[str]:
        conn = self._reader()
        try:
            return {r[0] for r in conn.execute("SELECT path FROM files")}
        finally:
            conn.close()

    def entries_in_range(
        self, lo: str, hi: str, inclusive_hi: bool = False
    ) -> list[Entry]:
        """返回 (lo, hi] 或 (lo, hi) 区间内的索引记录。"""
        op = "<=" if inclusive_hi else "<"
        conn = self._reader()
        try:
            rows = conn.execute(
                f"SELECT path,size,mtime_ns,inode FROM files"
                f" WHERE path > ? AND path {op} ? ORDER BY path",
                (lo, hi),
            ).fetchall()
        finally:
            conn.close()
        return [Entry(*r) for r in rows]

    def paths_after(self, lo: str, limit: int = 1000) -> list[str]:
        conn = self._reader()
        try:
            rows = conn.execute(
                "SELECT path FROM files WHERE path > ? ORDER BY path LIMIT ?",
                (lo, limit),
            ).fetchall()
        finally:
            conn.close()
        return [r[0] for r in rows]

    # ---- 对账游标 (持久化、崩溃可续) ----

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        conn = self._reader()
        try:
            row = conn.execute(
                "SELECT value FROM meta WHERE key=?", (key,)
            ).fetchone()
        finally:
            conn.close()
        return row[0] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self._write_lock:
            self._conn.execute(
                "INSERT INTO meta(key,value) VALUES(?,?)"
                " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )
            self._conn.commit()
