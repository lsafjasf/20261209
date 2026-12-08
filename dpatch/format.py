"""Streaming patch container with exact source and target identity checks."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import struct
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator

MAGIC = b"DPATCH1\n"
TRAILER_SIZE = 32
MAX_HEADER_SIZE = 1 << 20
COPY = 1
WRITE = 2
HASH_CHUNK = 1 << 22


class PatchError(Exception):
    """Patch is malformed, corrupt, or does not match the target file."""


@dataclass(frozen=True)
class PatchHeader:
    version: int
    base_size: int
    target_size: int
    base_sha256: str
    target_sha256: str
    block_size: int
    generator: str = "block-delta-v1"
    created_at: int = 0

    def to_bytes(self) -> bytes:
        payload = json.dumps(
            asdict(self), separators=(",", ":"), sort_keys=True
        ).encode("utf-8")
        return MAGIC + struct.pack("<Q", len(payload)) + payload

    @classmethod
    def from_bytes(cls, raw: bytes) -> "PatchHeader":
        if len(raw) < len(MAGIC) + 8 or not raw.startswith(MAGIC):
            raise PatchError("not a DPATCH1 file")
        header_size = struct.unpack("<Q", raw[len(MAGIC):len(MAGIC) + 8])[0]
        if header_size == 0 or header_size > MAX_HEADER_SIZE:
            raise PatchError("invalid patch header size")
        start = len(MAGIC) + 8
        if start + header_size > len(raw):
            raise PatchError("truncated patch header")
        try:
            obj = json.loads(raw[start:start + header_size])
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise PatchError(f"invalid patch header: {exc}") from exc
        required = {
            "version", "base_size", "target_size", "base_sha256",
            "target_sha256", "block_size", "generator", "created_at",
        }
        if not isinstance(obj, dict) or not required.issubset(obj):
            raise PatchError("patch header is missing required fields")
        try:
            header = cls(**{name: obj[name] for name in required})
        except (TypeError, ValueError) as exc:
            raise PatchError(f"invalid patch header fields: {exc}") from exc
        header.validate()
        return header

    def validate(self) -> None:
        if self.version != 1:
            raise PatchError(f"unsupported patch version: {self.version}")
        if self.base_size < 0 or self.target_size < 0:
            raise PatchError("negative file size in patch header")
        if self.block_size <= 0 or self.block_size > (1 << 30):
            raise PatchError("invalid block size in patch header")
        for name, value in (
            ("base_sha256", self.base_sha256),
            ("target_sha256", self.target_sha256),
        ):
            if len(value) != 64:
                raise PatchError(f"{name} must be a hex SHA-256")
            try:
                bytes.fromhex(value)
            except ValueError as exc:
                raise PatchError(f"{name} is not hex") from exc


def hash_file(path: os.PathLike[str] | str) -> tuple[int, str]:
    """Return (size, sha256) while reading the file in bounded chunks."""
    with open(path, "rb") as stream:
        return hash_stream(stream)


def hash_stream(stream: BinaryIO) -> tuple[int, str]:
    digest = hashlib.sha256()
    size = 0
    while True:
        block = stream.read(HASH_CHUNK)
        if not block:
            break
        digest.update(block)
        size += len(block)
    return size, digest.hexdigest()


def hash_fd(fd: int, size: int | None = None) -> tuple[int, str]:
    digest = hashlib.sha256()
    offset = 0
    limit = size
    while limit is None or offset < limit:
        count = HASH_CHUNK if limit is None else min(HASH_CHUNK, limit - offset)
        block = os.pread(fd, count, offset)
        if not block:
            break
        digest.update(block)
        offset += len(block)
    return offset, digest.hexdigest()


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_patch_atomic(
    patch_path: os.PathLike[str] | str,
    header: PatchHeader,
    ops: Iterable[tuple[str, int | bytes, int]],
) -> tuple[str, int]:
    """Write a patch atomically and return (content digest, patch size).

    Operations are either ("copy", source_offset, length) or
    ("write", payload_bytes, length). The trailing SHA-256 covers every byte
    before the trailer.
    """
    header.validate()
    path = Path(patch_path)
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    tmp_path = parent / (
        f".{path.name}.dpatch-tmp-{os.getpid()}-{secrets.token_hex(8)}"
    )
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    hasher = hashlib.sha256()
    total = 0

    def emit(data: bytes) -> None:
        nonlocal total
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written == 0:
                raise OSError("short write while creating patch")
            view = view[written:]
        hasher.update(data)
        total += len(data)

    try:
        head = header.to_bytes()
        emit(head)
        for kind, value, length in ops:
            if length < 0:
                raise PatchError("negative operation length")
            if kind == "copy":
                if not isinstance(value, int):
                    raise PatchError("copy operation needs an integer offset")
                emit(struct.pack("<BQQ", COPY, value, length))
            elif kind == "write":
                if not isinstance(value, bytes):
                    raise PatchError("write operation needs bytes")
                if len(value) != length:
                    raise PatchError("write payload length mismatch")
                emit(struct.pack("<BQ", WRITE, length))
                emit(value)
            else:
                raise PatchError(f"unknown operation: {kind}")
        trailer = hasher.digest()
        view = memoryview(trailer)
        while view:
            written = os.write(fd, view)
            if written == 0:
                raise OSError("short write while creating patch trailer")
            view = view[written:]
        total += len(trailer)
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(tmp_path, path)
        _fsync_dir(parent)
        return trailer.hex(), total
    except BaseException:
        if fd >= 0:
            os.close(fd)
        try:
            tmp_path.unlink()
        except FileNotFoundError:
            pass
        raise


class PatchReader:
    """Bounded-memory parser that verifies the patch trailer before finish()."""

    def __init__(self, patch_path: os.PathLike[str] | str):
        self.stream = open(patch_path, "rb")
        self.file_size = os.fstat(self.stream.fileno()).st_size
        self.hasher = hashlib.sha256()
        self.data_end = self.file_size - TRAILER_SIZE
        self.write_remaining = 0
        self.patch_digest: str | None = None
        try:
            self.header = self._read_header()
        except BaseException:
            self.stream.close()
            raise

    def _read_exact(self, size: int) -> bytes:
        data = self.stream.read(size)
        if len(data) != size:
            raise PatchError("truncated patch")
        self.hasher.update(data)
        return data

    def _read_header(self) -> PatchHeader:
        if self.file_size < len(MAGIC) + 8 + TRAILER_SIZE:
            raise PatchError("patch is too small")
        prefix = self._read_exact(len(MAGIC) + 8)
        header_size = struct.unpack("<Q", prefix[len(MAGIC):])[0]
        if header_size > MAX_HEADER_SIZE:
            raise PatchError("patch header is too large")
        header_raw = prefix + self._read_exact(header_size)
        header = PatchHeader.from_bytes(header_raw)
        if self.stream.tell() > self.data_end:
            raise PatchError("truncated patch header")
        return header

    def __enter__(self) -> "PatchReader":
        return self

    def __exit__(self, *_exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        self.stream.close()

    def next_op(self) -> tuple[str, int, int] | None:
        if self.write_remaining:
            raise PatchError("previous write payload was not consumed")
        pos = self.stream.tell()
        if pos == self.data_end:
            return None
        if pos > self.data_end or self.data_end - pos < 9:
            raise PatchError("truncated operation record")
        kind = struct.unpack("<B", self._read_exact(1))[0]
        if kind == COPY:
            if self.data_end - self.stream.tell() < 16:
                raise PatchError("truncated copy operation")
            offset, length = struct.unpack("<QQ", self._read_exact(16))
            if length > self.header.base_size:
                raise PatchError("copy length exceeds source size")
            if offset > self.header.base_size - length:
                raise PatchError("copy range exceeds source size")
            return ("copy", offset, length)
        if kind == WRITE:
            if self.data_end - self.stream.tell() < 8:
                raise PatchError("truncated write operation")
            length = struct.unpack("<Q", self._read_exact(8))[0]
            if length > self.data_end - self.stream.tell():
                raise PatchError("write payload exceeds patch size")
            self.write_remaining = length
            return ("write", 0, length)
        raise PatchError(f"unknown operation type: {kind}")

    def read_payload(self, limit: int = HASH_CHUNK) -> bytes:
        if self.write_remaining <= 0:
            raise PatchError("no write payload is active")
        count = min(limit, self.write_remaining)
        data = self._read_exact(count)
        self.write_remaining -= count
        return data

    def finish(self) -> None:
        if self.write_remaining:
            raise PatchError("write payload was not fully consumed")
        if self.stream.tell() != self.data_end:
            raise PatchError("unexpected bytes before patch trailer")
        trailer = self.stream.read(TRAILER_SIZE)
        if len(trailer) != TRAILER_SIZE:
            raise PatchError("truncated patch trailer")
        if not hmac.compare_digest(self.hasher.digest(), trailer):
            raise PatchError("patch checksum mismatch")
        self.patch_digest = trailer.hex()


def iter_patch_ops(reader: PatchReader) -> Iterator[tuple[str, int | bytes, int]]:
    """Yield operations, materialising write payloads for small/medium patches."""
    while True:
        op = reader.next_op()
        if op is None:
            break
        kind, offset, length = op
        if kind == "copy":
            yield (kind, offset, length)
        else:
            chunks: list[bytes] = []
            remaining = length
            while remaining:
                data = reader.read_payload()
                chunks.append(data)
                remaining -= len(data)
            yield (kind, b"".join(chunks), length)
