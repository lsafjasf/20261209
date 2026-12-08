"""SQLite persistence for the dependency index.

The database is an append-only version log plus one current-pointer row per
key.  Entity identity rows are never overwritten, so a reopened index cannot
turn a replacement into the same entity as its predecessor.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass

from .model import EntitySpec

SCHEMA = """
CREATE TABLE IF NOT EXISTS entities (
    version    TEXT PRIMARY KEY,
    key        TEXT NOT NULL,
    generation INTEGER NOT NULL,
    digest     TEXT,
    live       INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS parents (
    child    TEXT NOT NULL,
    parent   TEXT NOT NULL,
    ordinal  INTEGER NOT NULL,
    PRIMARY KEY (child, parent)
);
CREATE TABLE IF NOT EXISTS key_state (
    key             TEXT PRIMARY KEY,
    generation      INTEGER NOT NULL,
    current_version TEXT
);
CREATE TABLE IF NOT EXISTS meta (
    name  TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


@dataclass(frozen=True, slots=True)
class LoadedState:
    entities: list[tuple[str, str, int, str | None, int]]
    parents: list[tuple[str, str]]
    keys: list[tuple[str, int, str | None]]
    epoch: int


class SQLiteStore:
    def __init__(self, path: str):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    def load(self) -> LoadedState:
        entities = self._conn.execute(
            "SELECT version, key, generation, digest, live FROM entities"
        ).fetchall()
        parents = self._conn.execute(
            "SELECT child, parent FROM parents ORDER BY child, ordinal"
        ).fetchall()
        keys = self._conn.execute(
            "SELECT key, generation, current_version FROM key_state"
        ).fetchall()
        row = self._conn.execute(
            "SELECT value FROM meta WHERE name='epoch'"
        ).fetchone()
        epoch = int(row[0]) if row else 0
        return LoadedState(
            entities=[tuple(r) for r in entities],
            parents=[tuple(r) for r in parents],
            keys=[tuple(r) for r in keys],
            epoch=epoch,
        )

    def commit_put(
        self,
        version: str,
        key: str,
        generation: int,
        digest: str | None,
        parents: tuple[str, ...],
        old_version: str | None,
        epoch: int,
    ) -> None:
        with self._conn:
            if old_version is not None:
                self._conn.execute(
                    "UPDATE entities SET live=0 WHERE version=?", (old_version,)
                )
            self._conn.execute(
                "INSERT INTO entities(version,key,generation,digest,live)"
                " VALUES(?,?,?,?,1)",
                (version, key, generation, digest),
            )
            self._conn.executemany(
                "INSERT INTO parents(child,parent,ordinal) VALUES(?,?,?)",
                [(version, parent, i) for i, parent in enumerate(parents)],
            )
            self._conn.execute(
                "INSERT INTO key_state(key,generation,current_version)"
                " VALUES(?,?,?)"
                " ON CONFLICT(key) DO UPDATE SET"
                " generation=excluded.generation,"
                " current_version=excluded.current_version",
                (key, generation, version),
            )
            self._set_epoch(epoch)

    def commit_delete(
        self, key: str, old_version: str, generation: int, epoch: int
    ) -> None:
        with self._conn:
            self._conn.execute(
                "UPDATE entities SET live=0 WHERE version=?", (old_version,)
            )
            self._conn.execute(
                "INSERT INTO key_state(key,generation,current_version)"
                " VALUES(?,?,NULL)"
                " ON CONFLICT(key) DO UPDATE SET"
                " generation=excluded.generation, current_version=NULL",
                (key, generation),
            )
            self._set_epoch(epoch)

    def commit_generation(self, key: str, generation: int, epoch: int) -> None:
        """Persist a tombstone generation for a key with no live entity."""
        with self._conn:
            self._conn.execute(
                "INSERT INTO key_state(key,generation,current_version)"
                " VALUES(?,?,NULL)"
                " ON CONFLICT(key) DO UPDATE SET"
                " generation=excluded.generation, current_version=NULL",
                (key, generation),
            )
            self._set_epoch(epoch)

    def replace_all(self, specs: list[EntitySpec], epoch: int) -> None:
        with self._conn:
            self._conn.execute("DELETE FROM parents")
            self._conn.execute("DELETE FROM entities")
            self._conn.execute("DELETE FROM key_state")
            for spec in specs:
                generation = spec.generation if spec.generation is not None else 1
                self._conn.execute(
                    "INSERT INTO entities(version,key,generation,digest,live)"
                    " VALUES(?,?,?,?,1)",
                    (spec.version, spec.key, generation, spec.digest),
                )
                self._conn.executemany(
                    "INSERT INTO parents(child,parent,ordinal) VALUES(?,?,?)",
                    [
                        (spec.version, parent, i)
                        for i, parent in enumerate(spec.parents)
                    ],
                )
                self._conn.execute(
                    "INSERT INTO key_state(key,generation,current_version)"
                    " VALUES(?,?,?)",
                    (spec.key, generation, spec.version),
                )
            self._set_epoch(epoch)

    def _set_epoch(self, epoch: int) -> None:
        self._conn.execute(
            "INSERT INTO meta(name,value) VALUES('epoch', ?)"
            " ON CONFLICT(name) DO UPDATE SET value=excluded.value",
            (str(epoch),),
        )
