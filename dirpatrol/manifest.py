"""Streaming, immutable manifests backed by SQLite."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from typing import Iterator
from urllib.parse import quote

from .errors import ManifestError
from .model import Entry, Kind
from .stableio import DIGEST_ALGORITHM, DIGEST_SIZE

FORMAT_VERSION = 1
BATCH_SIZE = 2_000

_SCHEMA = """
CREATE TABLE meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE entries (
    path BLOB PRIMARY KEY,
    kind TEXT NOT NULL,
    size INTEGER,
    digest BLOB,
    target BLOB
) WITHOUT ROWID;

CREATE INDEX entries_kind ON entries(kind);
"""


def _path_blob(path: str) -> bytes:
    return os.fsencode(path)


def _path_text(blob: bytes) -> str:
    return os.fsdecode(blob)


def _kind(value: str) -> Kind:
    try:
        return Kind(value)
    except ValueError as exc:
        raise ManifestError(f"unknown entry kind {value!r}") from exc


class Manifest:
    """A validated, read-only view of a complete snapshot."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        if not self.path.is_file():
            raise ManifestError(f"manifest does not exist: {self.path}")
        uri = self.path.resolve().as_uri() + "?mode=ro&immutable=1"
        try:
            self._conn = sqlite3.connect(
                uri, uri=True, check_same_thread=False
            )
            # The main database is opened with mode=ro&immutable=1.  Do not
            # use PRAGMA query_only here: SQLite applies it to TEMP tables too,
            # while the verifier needs a file-backed temp index for huge dirs.
            self._validate()
        except sqlite3.Error as exc:
            raise ManifestError(f"cannot open manifest {self.path}: {exc}") from exc

    def _validate(self) -> None:
        meta = dict(
            self._conn.execute("SELECT key, value FROM meta").fetchall()
        )
        if meta.get("format_version") != str(FORMAT_VERSION):
            raise ManifestError(
                f"unsupported manifest format: {meta.get('format_version')!r}"
            )
        if meta.get("digest_algorithm") != DIGEST_ALGORITHM:
            raise ManifestError(
                "manifest digest algorithm differs from the scanner"
            )
        if meta.get("complete") != "1":
            raise ManifestError("manifest is not a complete snapshot")
        rows, files, total_bytes = self._conn.execute(
            "SELECT COUNT(*), "
            "COALESCE(SUM(CASE WHEN kind='file' THEN 1 ELSE 0 END), 0), "
            "COALESCE(SUM(CASE WHEN kind='file' THEN size ELSE 0 END), 0) "
            "FROM entries"
        ).fetchone()
        if (
            int(meta.get("entries", "-1")) != rows
            or int(meta.get("files", "-1")) != files
            or int(meta.get("bytes", "-1")) != total_bytes
        ):
            raise ManifestError("manifest counters do not match its entries")
        bad = self._conn.execute(
            "SELECT path FROM entries WHERE "
            "kind NOT IN ('file', 'directory', 'symlink') OR "
            "(kind='file' AND (digest IS NULL OR length(digest) != ? "
            "OR size IS NULL OR size < 0)) OR "
            "(kind='symlink' AND (digest IS NULL OR length(digest) != ? "
            "OR size IS NULL OR target IS NULL)) OR "
            "(kind='directory' AND (digest IS NOT NULL OR size IS NOT NULL)) "
            "LIMIT 1",
            (DIGEST_SIZE, DIGEST_SIZE),
        ).fetchone()
        if bad is not None:
            raise ManifestError(
                f"manifest entry is malformed: {_path_text(bad[0])!r}"
            )
        self.meta = meta
        self.expected_entries = int(meta.get("entries", "0"))
        self.files = int(meta.get("files", "0"))
        self.snapshot_bytes = int(meta.get("bytes", "0"))

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "Manifest":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def entries(self) -> Iterator[Entry]:
        cursor = self._conn.execute(
            "SELECT path, kind, size, digest, target FROM entries "
            "ORDER BY path"
        )
        while rows := cursor.fetchmany(BATCH_SIZE):
            for path, kind, size, digest, target in rows:
                yield Entry(
                    path=_path_text(path),
                    kind=_kind(kind),
                    size=size,
                    digest=digest,
                    target=_path_text(target) if target is not None else None,
                )

    def lookup(self, path: str) -> Entry | None:
        row = self._conn.execute(
            "SELECT kind, size, digest, target FROM entries WHERE path=?",
            (_path_blob(path),),
        ).fetchone()
        if row is None:
            return None
        kind, size, digest, target = row
        return Entry(
            path=path,
            kind=_kind(kind),
            size=size,
            digest=digest,
            target=_path_text(target) if target is not None else None,
        )

    def connection(self) -> sqlite3.Connection:
        """Internal read-only connection used by the verifier."""

        return self._conn

    def validate_digest_size(self) -> None:
        for entry in self.entries():
            if entry.kind is Kind.FILE:
                if entry.digest is None or len(entry.digest) != DIGEST_SIZE:
                    raise ManifestError(f"invalid digest for {entry.path!r}")


class ManifestWriter:
    """Create a manifest in a private temp file and publish atomically."""

    def __init__(self, destination: str | os.PathLike[str], root: str) -> None:
        self.destination = Path(destination)
        self.destination.parent.mkdir(parents=True, exist_ok=True)
        self.temp_path = self.destination.with_name(
            f".{self.destination.name}.{os.getpid()}.tmp"
        )
        if self.temp_path.exists():
            self.temp_path.unlink()
        self._conn = sqlite3.connect(self.temp_path)
        self._conn.execute("PRAGMA journal_mode=OFF")
        self._conn.execute("PRAGMA synchronous=OFF")
        self._conn.execute("PRAGMA temp_store=FILE")
        self._conn.executescript(_SCHEMA)
        self._conn.execute(
            "INSERT INTO meta VALUES ('format_version', ?)",
            (str(FORMAT_VERSION),),
        )
        self._conn.execute(
            "INSERT INTO meta VALUES ('digest_algorithm', ?)",
            (DIGEST_ALGORITHM,),
        )
        self._conn.execute(
            "INSERT INTO meta VALUES ('root_fs_hex', ?)",
            (os.fsencode(root).hex(),),
        )
        self._conn.execute("INSERT INTO meta VALUES ('complete', '0')")
        self._root = root
        self._entries = 0
        self._files = 0
        self._bytes = 0
        self._pending: list[tuple[bytes, str, int | None, bytes | None, bytes | None]] = []
        self._closed = False

    def add(self, entry: Entry) -> None:
        target = _path_blob(entry.target) if entry.target is not None else None
        self._pending.append(
            (_path_blob(entry.path), entry.kind.value, entry.size, entry.digest, target)
        )
        self._entries += 1
        if entry.kind is Kind.FILE:
            self._files += 1
            self._bytes += int(entry.size or 0)
        if len(self._pending) >= BATCH_SIZE:
            self.flush()

    def flush(self) -> None:
        if not self._pending:
            return
        self._conn.executemany(
            "INSERT INTO entries(path, kind, size, digest, target) VALUES (?, ?, ?, ?, ?)",
            self._pending,
        )
        self._pending.clear()

    def publish(self) -> None:
        if self._closed:
            raise ManifestError("manifest writer is already closed")
        self.flush()
        self._conn.executemany(
            "INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)",
            (
                ("entries", str(self._entries)),
                ("files", str(self._files)),
                ("bytes", str(self._bytes)),
                ("complete", "1"),
            ),
        )
        self._conn.commit()
        self._conn.close()
        self._closed = True
        with open(self.temp_path, "rb") as stream:
            os.fsync(stream.fileno())
        os.replace(self.temp_path, self.destination)
        try:
            directory_fd = os.open(
                self.destination.parent,
                os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
            )
        except OSError:
            return
        try:
            os.fsync(directory_fd)
        except OSError:
            # The rename is already atomic; directory fsync is best-effort on
            # filesystems that reject it.
            pass
        finally:
            os.close(directory_fd)

    def abort(self) -> None:
        if self._closed:
            return
        try:
            self._conn.close()
        finally:
            self._closed = True
            try:
                self.temp_path.unlink()
            except FileNotFoundError:
                pass

    def __enter__(self) -> "ManifestWriter":
        return self

    def __exit__(self, exc_type: object, *exc: object) -> None:
        if exc_type is None:
            self.publish()
        else:
            self.abort()

