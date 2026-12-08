"""Content-addressed, immutable chunk storage."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from typing import Iterable, Iterator, Optional


DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024


class ChunkStore:
    """Store chunks by SHA-256, with atomic file publication."""

    def __init__(self, root: Path | str, fsync: bool = True) -> None:
        self.root = Path(root)
        self.fsync = fsync
        self.directory = self.root / "chunks"
        self.directory.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def digest(data: bytes) -> str:
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def split(data: bytes, chunk_size: int) -> Iterator[bytes]:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        for offset in range(0, len(data), chunk_size):
            yield data[offset : offset + chunk_size]

    def _path(self, digest: str) -> Path:
        if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("invalid SHA-256 digest")
        return self.directory / digest[:2] / digest[2:]

    def has(self, digest: str) -> bool:
        return self._path(digest).is_file()

    def put(self, data: bytes, expected_digest: Optional[str] = None) -> str:
        digest = self.digest(data)
        if expected_digest is not None and digest != expected_digest:
            raise ValueError(f"chunk digest mismatch: expected {expected_digest}")
        path = self._path(digest)
        if path.is_file():
            return digest
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix=".chunk-", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                if self.fsync:
                    os.fsync(handle.fileno())
            os.replace(temporary, path)
            if self.fsync:
                self._fsync_directory(path.parent)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return digest

    def get(self, digest: str) -> bytes:
        path = self._path(digest)
        try:
            data = path.read_bytes()
        except FileNotFoundError as exc:
            raise KeyError(digest) from exc
        if self.digest(data) != digest:
            raise ValueError(f"chunk corruption for {digest}")
        return data

    def iter_digests(self) -> Iterable[str]:
        for prefix in sorted(self.directory.iterdir()):
            if not prefix.is_dir():
                continue
            for chunk in sorted(prefix.iterdir()):
                if chunk.is_file() and not chunk.name.startswith("."):
                    yield prefix.name + chunk.name

    @staticmethod
    def _fsync_directory(path: Path) -> None:
        try:
            descriptor = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
