"""Streaming, checksummed manifest format.

Each line is one compact JSON object.  The first line is a header and the
last line is a checksum of every preceding byte.  Readers therefore need only
one bounded line buffer, never the whole manifest or the whole source tree.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from .errors import InvalidManifestError

FORMAT = "reliable-backup/1"
SUFFIX = ".rbmanifest"


@dataclass(frozen=True)
class ManifestHeader:
    backup_id: str
    snapshot_time_ns: int
    created_at_ns: int
    source_kind: str
    entry_count: int
    file_count: int
    total_bytes: int
    chunk_size: int


def _json_bytes(value: dict) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        .encode("utf-8")
        + b"\n"
    )


def _as_int(value, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise InvalidManifestError(f"manifest field {field!r} is not an integer")
    return value


def _as_str(value, field: str) -> str:
    if not isinstance(value, str):
        raise InvalidManifestError(f"manifest field {field!r} is not a string")
    return value


class ManifestWriter:
    """Write a manifest to a temporary path, then call ``finish``."""

    def __init__(self, temp_path: Path, header: dict, *, fsync: bool = True):
        self.path = Path(temp_path)
        self._fsync = fsync
        self._hash = hashlib.sha256()
        self._handle = open(self.path, "xb")
        self._finished = False
        self._bytes_written = 0
        self._write(header)

    def _write(self, value: dict) -> None:
        raw = _json_bytes(value)
        self._hash.update(raw)
        self._handle.write(raw)
        self._bytes_written += len(raw)

    @property
    def bytes_written(self) -> int:
        return self._bytes_written

    def add_dir(self, path: str, mode: int | None, mtime_ns: int | None) -> None:
        self._write(
            {"t": "d", "path": path, "mode": mode, "mtime_ns": mtime_ns}
        )

    def begin_file(
        self, path: str, size: int, mode: int | None, mtime_ns: int | None
    ) -> None:
        self._write(
            {
                "t": "f",
                "path": path,
                "size": size,
                "mode": mode,
                "mtime_ns": mtime_ns,
            }
        )

    def add_chunk(self, sha256: str, size: int) -> None:
        self._write({"t": "c", "sha256": sha256, "size": size})

    def end_file(self, sha256: str) -> None:
        self._write({"t": "e", "sha256": sha256})

    def finish(self) -> str:
        """Flush, fsync, and append the checksum trailer. Returns body hash."""
        if self._finished:
            return self._hash.hexdigest()
        body_hash = self._hash.hexdigest()
        trailer = _json_bytes({"t": "sum", "sha256": body_hash})
        self._handle.write(trailer)
        self._bytes_written += len(trailer)
        self._handle.flush()
        if self._fsync:
            import os

            os.fsync(self._handle.fileno())
        self._handle.close()
        self._finished = True
        return body_hash

    def abort(self) -> None:
        if not self._finished:
            self._handle.close()
            self._finished = True


class ManifestReader:
    """Validate a manifest while yielding entries in O(line-length) memory."""

    def __init__(self, path: str | Path, *, max_line_bytes: int = 1 << 20):
        self.path = Path(path)
        self._max_line_bytes = max_line_bytes
        self._handle = open(self.path, "rb")
        self._hash = hashlib.sha256()
        self._sum_seen = False
        self.body_sha256: str | None = None
        self.header = self._read_header()

    def _line(self) -> bytes:
        raw = self._handle.readline(self._max_line_bytes + 1)
        if len(raw) > self._max_line_bytes:
            raise InvalidManifestError(f"manifest line is too long: {self.path}")
        return raw

    def _decode(self, raw: bytes) -> dict:
        if not raw.endswith(b"\n"):
            raise InvalidManifestError(f"manifest line is not newline-terminated: {self.path}")
        try:
            value = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InvalidManifestError(f"invalid manifest JSON: {self.path}: {exc}") from exc
        if not isinstance(value, dict):
            raise InvalidManifestError(f"manifest line is not an object: {self.path}")
        return value

    def _read_header(self) -> ManifestHeader:
        raw = self._line()
        if not raw:
            raise InvalidManifestError(f"empty manifest: {self.path}")
        value = self._decode(raw)
        if value.get("t") != "h" or value.get("format") != FORMAT:
            raise InvalidManifestError(f"unsupported manifest header: {self.path}")
        self._hash.update(raw)
        return ManifestHeader(
            backup_id=_as_str(value.get("backup_id"), "backup_id"),
            snapshot_time_ns=_as_int(value.get("snapshot_time_ns"), "snapshot_time_ns"),
            created_at_ns=_as_int(value.get("created_at_ns"), "created_at_ns"),
            source_kind=_as_str(value.get("source_kind"), "source_kind"),
            entry_count=_as_int(value.get("entry_count"), "entry_count"),
            file_count=_as_int(value.get("file_count"), "file_count"),
            total_bytes=_as_int(value.get("total_bytes"), "total_bytes"),
            chunk_size=_as_int(value.get("chunk_size"), "chunk_size"),
        )

    def entries(self) -> Iterator[dict]:
        if self._sum_seen:
            return
        while True:
            raw = self._line()
            if not raw:
                raise InvalidManifestError(f"manifest is missing checksum trailer: {self.path}")
            value = self._decode(raw)
            if value.get("t") == "sum":
                expected = _as_str(value.get("sha256"), "sha256")
                actual = self._hash.hexdigest()
                if expected != actual:
                    raise InvalidManifestError(
                        f"manifest checksum mismatch: {self.path}"
                    )
                if self._handle.read(1):
                    raise InvalidManifestError(
                        f"data follows manifest checksum trailer: {self.path}"
                    )
                self._sum_seen = True
                self.body_sha256 = actual
                return
            if self._sum_seen:
                raise InvalidManifestError(f"manifest trailer is not last: {self.path}")
            self._hash.update(raw)
            yield value

    def finish(self) -> None:
        if not self._sum_seen:
            for _ in self.entries():
                pass

    def close(self) -> None:
        self._handle.close()

    def __enter__(self) -> "ManifestReader":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
