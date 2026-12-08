"""On-disk audit frame format.

Every frame is self-describing and independently checked:

    magic(4) version(1) flags(1) header_len(2)
    seq(8) timestamp_ns(8) payload_len(4) prev_digest(32)
    header_crc32(4)
    payload(payload_len)
    digest(32)

``header_crc32`` catches a torn/bit-flipped header.  ``digest`` is
SHA-256 over the header prefix and payload, so every byte of the record is
covered.  It also includes the previous record's digest, forming a hash chain:
a missing, reordered, or edited record is visible even when the attacker also
updates the per-frame checksum.
"""

from __future__ import annotations

import hashlib
import struct
import zlib
from dataclasses import dataclass

MAGIC = b"AULG"
VERSION = 1
HEADER_SIZE = 64
DIGEST_SIZE = 32
MAX_PAYLOAD = 64 * 1024 * 1024

_HEADER = struct.Struct(">4sBBHQQI32sI")
_HEADER_PREFIX = struct.Struct(">4sBBHQQI32s")
_U32 = struct.Struct(">I")


class FrameError(Exception):
    """A header or record is not a valid audit frame."""

    def __init__(self, kind: str, detail: str):
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.detail = detail


@dataclass(frozen=True)
class FrameHeader:
    version: int
    flags: int
    header_size: int
    seq: int
    timestamp_ns: int
    payload_len: int
    prev_digest: bytes
    header_crc: int


def record_digest(prefix: bytes, payload: bytes) -> bytes:
    """Digest of one frame, chained to the previous frame's digest."""
    hasher = hashlib.sha256()
    hasher.update(prefix)
    hasher.update(payload)
    return hasher.digest()


def encode_frame(
    seq: int,
    timestamp_ns: int,
    payload: bytes,
    prev_digest: bytes,
    flags: int = 0,
) -> tuple[bytes, bytes]:
    """Return ``(frame_bytes, digest)`` for one record."""
    if not 1 <= seq < 1 << 64:
        raise ValueError("seq must fit in uint64 and be positive")
    if not 0 <= timestamp_ns < 1 << 64:
        raise ValueError("timestamp_ns must fit in uint64")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError(f"payload exceeds {MAX_PAYLOAD} bytes")
    if len(prev_digest) != DIGEST_SIZE:
        raise ValueError("prev_digest must be 32 bytes")
    if not 0 <= flags < 1 << 8:
        raise ValueError("flags must fit in uint8")

    prefix = _HEADER_PREFIX.pack(
        MAGIC, VERSION, flags, HEADER_SIZE, seq, timestamp_ns,
        len(payload), prev_digest,
    )
    header = prefix + _U32.pack(zlib.crc32(prefix) & 0xFFFFFFFF)
    digest = record_digest(prefix, payload)
    return header + payload + digest, digest


def decode_header(raw: bytes) -> FrameHeader:
    """Parse and validate a 64-byte frame header."""
    if len(raw) != HEADER_SIZE:
        raise FrameError("short_header", f"got {len(raw)} bytes")
    try:
        magic, version, flags, header_size, seq, timestamp_ns, payload_len, \
            prev_digest, header_crc = _HEADER.unpack(raw)
    except struct.error as exc:
        raise FrameError("bad_header", str(exc)) from exc
    if magic != MAGIC:
        raise FrameError("bad_magic", repr(magic))
    if version != VERSION:
        raise FrameError("bad_version", str(version))
    if header_size != HEADER_SIZE:
        raise FrameError("bad_header_size", str(header_size))
    prefix = raw[:HEADER_SIZE - _U32.size]
    actual = zlib.crc32(prefix) & 0xFFFFFFFF
    if actual != header_crc:
        raise FrameError(
            "header_crc_mismatch",
            f"stored={header_crc:#x} computed={actual:#x}",
        )
    if payload_len > MAX_PAYLOAD:
        raise FrameError("payload_too_large", str(payload_len))
    if seq == 0:
        raise FrameError("bad_seq", "seq must be positive")
    return FrameHeader(
        version, flags, header_size, seq, timestamp_ns,
        payload_len, prev_digest, header_crc,
    )


def decode_frame(raw: bytes, offset: int = 0) -> tuple[FrameHeader, bytes, bytes]:
    """Decode and fully verify one complete frame.

    Returns ``(header, payload, digest)``.  The caller must already have
    checked that ``raw`` contains the complete frame.
    """
    header = decode_header(raw[:HEADER_SIZE])
    total = HEADER_SIZE + header.payload_len + DIGEST_SIZE
    if len(raw) < total:
        raise FrameError("short_frame", f"need {total}, got {len(raw)}")
    payload = raw[HEADER_SIZE:HEADER_SIZE + header.payload_len]
    digest = raw[HEADER_SIZE + header.payload_len:total]
    prefix = raw[:HEADER_SIZE - _U32.size]
    actual = record_digest(prefix, payload)
    if actual != digest:
        raise FrameError(
            "digest_mismatch",
            f"offset={offset} stored={digest.hex()} computed={actual.hex()}",
        )
    return header, payload, digest
