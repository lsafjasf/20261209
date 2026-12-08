"""RCF (Record Container Format) v1: streaming framed binary container.

Layout (all integers little-endian)::

    b"RCF" + u8(version=1)            # 4-byte prefix
    Header frame                      # JSON header + CRC32
    Data frame 0
    Data frame 1
    ...
    End frame                         # totals + header CRC binding

Each frame is self-delimiting and checksummed::

    u32le body_len | body[body_len] | u32le crc32(body)

A data frame body::

    u8 kind=1 | u32le index | u64le input_start | u64le input_end
    | u32le record_count | u8 compression (0=none, 1=zlib)
    | u32le payload_len | tagged-record payload

The ``input_start/input_end`` offsets are line boundaries in the source
JSONL.  Because every frame is length-prefixed and CRC-protected, a process
killed mid-write leaves at most one torn trailing frame: ``scan_rcf`` stops at
the first bad frame and the converter truncates there and resumes from the
last intact frame's ``input_end``.  The final destination path is only ever
created by an atomic ``os.replace`` of a fully written, fsynced stage.
"""

from __future__ import annotations

import fcntl
import json
import os
import struct
import zlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any
import uuid

from .model import ByteReader, LosslessError

MAGIC = b"RCF"
VERSION = 1
PREFIX = MAGIC + bytes([VERSION])

KIND_DATA = 1
KIND_END = 2

COMPRESS_NONE = 0
COMPRESS_ZLIB = 1

_U32 = struct.Struct("<I")
_U64 = struct.Struct("<Q")

# A sanity bound on a single frame body (chunk targets are MiB-sized; this
# only rejects absurd length prefixes from a torn/corrupt file).
MAX_FRAME_BODY = 256 * 1024 * 1024

STAGE_SUFFIX = ".convstage"
LOCK_SUFFIX = ".convlock"


class ConversionBusy(LosslessError):
    """Another live converter holds the output lock."""


class FrameTruncated(LosslessError):
    def __init__(self, start: int, reason: str) -> None:
        super().__init__(f"truncated frame at offset {start}: {reason}")
        self.start = start


def crc32_bytes(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def compress_payload(payload: bytes, mode: str) -> tuple[bytes, int]:
    if mode == "none":
        return payload, COMPRESS_NONE
    if mode == "zlib":
        return zlib.compress(payload, level=1), COMPRESS_ZLIB
    raise LosslessError(f"unknown compression mode {mode!r}")


def decompress_payload(payload: bytes, compression: int) -> bytes:
    if compression == COMPRESS_NONE:
        return payload
    if compression == COMPRESS_ZLIB:
        return zlib.decompress(payload)
    raise LosslessError(f"unknown compression tag {compression}")


def make_header(
    *,
    source_arg: str,
    source_real: str,
    source_size: int,
    source_mtime_ns: int,
    chunk_target: int,
    compression: str,
    meta: dict[str, Any] | None,
    extensions: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "fmt": "rcf",
        "ver": VERSION,
        "job_id": uuid.uuid4().hex,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "source_path": source_arg,
        "source_real": source_real,
        "source_size": source_size,
        "source_mtime_ns": source_mtime_ns,
        "chunk_target": chunk_target,
        "compression": compression,
        "codec": "jsonl-tagged-v1",
        "meta": meta if meta is not None else {},
        "extensions": extensions,
    }


def encode_header_payload(header: dict[str, Any]) -> bytes:
    return json.dumps(
        header, ensure_ascii=False, separators=(",", ":"), sort_keys=False
    ).encode("utf-8")


def write_frame(f: Any, body: bytes) -> None:
    """Append one complete frame and flush it to the OS."""
    f.write(_U32.pack(len(body)))
    f.write(body)
    f.write(_U32.pack(crc32_bytes(body)))
    f.flush()


def write_new_stage_prefix(f: Any, header: dict[str, Any]) -> int:
    """Write magic/version plus the header frame. Returns header CRC."""
    f.write(PREFIX)
    payload = encode_header_payload(header)
    write_frame(f, payload)
    f.flush()
    os.fsync(f.fileno())
    return crc32_bytes(payload)


def build_data_body(
    *,
    index: int,
    input_start: int,
    input_end: int,
    record_count: int,
    compression: int,
    payload: bytes,
) -> bytes:
    return (
        bytes([KIND_DATA])
        + _U32.pack(index)
        + _U64.pack(input_start)
        + _U64.pack(input_end)
        + _U32.pack(record_count)
        + bytes([compression])
        + _U32.pack(len(payload))
        + payload
    )


def build_end_body(total_records: int, total_chunks: int, header_crc: int) -> bytes:
    return (
        bytes([KIND_END])
        + _U32.pack(0)
        + _U64.pack(total_records)
        + _U32.pack(total_chunks)
        + _U32.pack(header_crc)
    )


@dataclass
class FrameInfo:
    kind: int
    start: int = 0
    end: int = 0
    index: int = -1
    input_start: int = 0
    input_end: int = 0
    record_count: int = 0
    compression: int = COMPRESS_NONE
    payload: bytes = b""
    total_records: int = 0
    total_chunks: int = 0
    header_crc: int = 0


@dataclass
class RcfScan:
    path: str
    magic_ok: bool = False
    header_ok: bool = False
    header: dict[str, Any] | None = None
    header_crc: int = 0
    header_end: int = 0
    frames: list[FrameInfo] = field(default_factory=list)
    good_end: int = 0
    torn_at: int | None = None
    crc_failure: bool = False
    complete: bool = False
    error: str | None = None

    @property
    def data_frames(self) -> list[FrameInfo]:
        return [frame for frame in self.frames if frame.kind == KIND_DATA]

    @property
    def last_input_end(self) -> int:
        data = self.data_frames
        return data[-1].input_end if data else 0

    @property
    def next_index(self) -> int:
        data = self.data_frames
        return (data[-1].index + 1) if data else 0

    def totals_consistent(self) -> bool:
        """Check index sequence, offsets and End-frame totals."""
        data = self.data_frames
        end_frames = [frame for frame in self.frames if frame.kind == KIND_END]
        if len(end_frames) != 1:
            return False
        end = end_frames[0]
        if end.header_crc != self.header_crc:
            return False
        if end.total_chunks != len(data):
            return False
        if end.total_records != sum(frame.record_count for frame in data):
            return False
        previous_end = 0
        for expected_index, frame in enumerate(data):
            if frame.index != expected_index:
                return False
            if frame.input_start != previous_end:
                return False
            if frame.input_end < frame.input_start:
                return False
            previous_end = frame.input_end
        return True


@dataclass
class _FrameRead:
    body: bytes
    crc_ok: bool
    start: int
    end: int


def _read_frame(f: Any) -> _FrameRead | None:
    """Read one frame envelope. None means clean EOF at a frame boundary."""
    start = f.tell()
    length_raw = f.read(4)
    if length_raw == b"":
        return None
    if len(length_raw) < 4:
        raise FrameTruncated(start, "short body-length prefix")
    body_len = _U32.unpack(length_raw)[0]
    if body_len > MAX_FRAME_BODY:
        raise FrameTruncated(start, f"body length {body_len} exceeds sanity bound")
    body = f.read(body_len)
    crc_raw = f.read(4)
    if len(body) < body_len or len(crc_raw) < 4:
        raise FrameTruncated(start, "short frame body or CRC")
    (crc,) = _U32.unpack(crc_raw)
    return _FrameRead(
        body=body,
        crc_ok=(crc32_bytes(body) == crc),
        start=start,
        end=f.tell(),
    )


def parse_frame_body(body: bytes, *, keep_payload: bool = True) -> FrameInfo:
    """Parse a frame body.

    Scanning for recovery only needs frame metadata; call with
    ``keep_payload=False`` so chunk payload bytes are not retained (the scan
    of a 10 GB file must stay O(number-of-chunks) in memory).
    """
    reader = ByteReader(body)
    kind = reader.read_u8()
    if kind == KIND_DATA:
        index = reader.read_u32()
        input_start = reader.read_u64()
        input_end = reader.read_u64()
        record_count = reader.read_u32()
        compression = reader.read_u8()
        payload_len = reader.read_u32()
        if payload_len > reader.remaining():
            raise LosslessError("data frame payload length exceeds body")
        if keep_payload:
            payload = reader.take(payload_len)
        else:
            reader.pos += payload_len
            payload = b""
        if reader.remaining() != 0:
            raise LosslessError("data frame has trailing bytes")
        return FrameInfo(
            kind=kind,
            index=index,
            input_start=input_start,
            input_end=input_end,
            record_count=record_count,
            compression=compression,
            payload=payload,
        )
    if kind == KIND_END:
        reader.read_u32()  # reserved
        total_records = reader.read_u64()
        total_chunks = reader.read_u32()
        header_crc = reader.read_u32()
        if reader.remaining() != 0:
            raise LosslessError("end frame has trailing bytes")
        return FrameInfo(
            kind=kind,
            total_records=total_records,
            total_chunks=total_chunks,
            header_crc=header_crc,
        )
    raise LosslessError(f"unknown frame kind {kind}")


def scan_rcf(path: str) -> RcfScan:
    """Validate every frame and locate the last intact boundary.

    A torn or CRC-bad trailing frame stops the scan; ``good_end`` is the
    offset safe to resume from (truncate there before appending).
    """
    scan = RcfScan(path=path)
    try:
        f = open(path, "rb")
    except OSError as exc:
        scan.error = str(exc)
        return scan
    with f:
        if f.read(len(PREFIX)) != PREFIX:
            scan.error = "bad RCF magic/version"
            return scan
        scan.magic_ok = True
        try:
            header_frame = _read_frame(f)
        except FrameTruncated as exc:
            scan.torn_at = exc.start
            scan.error = str(exc)
            return scan
        if header_frame is None or not header_frame.crc_ok:
            scan.torn_at = header_frame.start if header_frame else 0
            scan.error = "header frame CRC mismatch or missing"
            return scan
        try:
            header = json.loads(header_frame.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            scan.torn_at = header_frame.start
            scan.error = f"invalid header JSON: {exc}"
            return scan
        if not isinstance(header, dict) or header.get("fmt") != "rcf":
            scan.error = "header is not an RCF header"
            return scan
        scan.header_ok = True
        scan.header = header
        scan.header_crc = crc32_bytes(header_frame.body)
        scan.header_end = header_frame.end
        scan.good_end = header_frame.end

        while True:
            try:
                frame_read = _read_frame(f)
            except FrameTruncated as exc:
                scan.torn_at = exc.start
                break
            if frame_read is None:
                break
            if not frame_read.crc_ok:
                scan.crc_failure = True
                scan.torn_at = frame_read.start
                break
            try:
                info = parse_frame_body(frame_read.body, keep_payload=False)
            except LosslessError as exc:
                scan.torn_at = frame_read.start
                scan.error = str(exc)
                break
            info.start = frame_read.start
            info.end = frame_read.end
            scan.frames.append(info)
            scan.good_end = frame_read.end
            if info.kind == KIND_END:
                scan.complete = True
                break
    return scan


def read_header_only(path: str) -> dict[str, Any]:
    """Read just the header (cheap; used by ``rcf header/info``)."""
    with open(path, "rb") as f:
        if f.read(len(PREFIX)) != PREFIX:
            raise LosslessError(f"{path}: not an RCF file (bad magic)")
        frame = _read_frame(f)
        if frame is None or not frame.crc_ok:
            raise LosslessError(f"{path}: unreadable RCF header frame")
        header = json.loads(frame.body.decode("utf-8"))
        if not isinstance(header, dict) or header.get("fmt") != "rcf":
            raise LosslessError(f"{path}: not an RCF header")
        return header


def read_end_totals(path: str) -> FrameInfo | None:
    """Best-effort parse of the fixed-size End frame from the file tail."""
    end_body_size = 1 + 4 + 8 + 4 + 4
    tail_size = 4 + end_body_size + 4
    try:
        size = os.path.getsize(path)
        if size < tail_size + len(PREFIX):
            return None
        with open(path, "rb") as f:
            f.seek(size - tail_size)
            tail = f.read(tail_size)
        body_len = _U32.unpack_from(tail, 0)[0]
        if body_len != end_body_size:
            return None
        body = tail[4:4 + end_body_size]
        (crc,) = _U32.unpack_from(tail, 4 + end_body_size)
        if crc32_bytes(body) != crc:
            return None
        info = parse_frame_body(body)
        return info if info.kind == KIND_END else None
    except OSError:
        return None


def stage_path_for(output: str) -> str:
    return output + STAGE_SUFFIX


def lock_path_for(output: str) -> str:
    return output + LOCK_SUFFIX


def fsync_directory(path: str) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_stage(stage_path: str, final_path: str) -> None:
    """Atomically publish the stage as the final output and fsync dir."""
    os.replace(stage_path, final_path)
    fsync_directory(os.path.dirname(os.path.abspath(final_path)) or ".")


class StageLock:
    """Non-blocking advisory lock tied to an output path."""

    def __init__(self, output: str) -> None:
        self.output = output
        self.lock_path = lock_path_for(output)
        self._fd: int | None = None

    def acquire(self) -> "StageLock":
        self._fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(self._fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(self._fd)
            self._fd = None
            raise ConversionBusy(
                f"another conversion is writing {self.output} "
                f"(lock {self.lock_path} is held)"
            ) from exc
        os.ftruncate(self._fd, 0)
        os.write(self._fd, f"{os.getpid()}\n".encode("ascii"))
        return self

    def release(self, *, unlink: bool = True) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None
        if unlink:
            try:
                os.unlink(self.lock_path)
            except FileNotFoundError:
                pass

    def __enter__(self) -> "StageLock":
        return self.acquire()

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.release()


def remove_artifact(path: str) -> None:
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
