"""Length-prefixed, CRC-protected frame codec for the durable record log.

Frame layout (all integers big-endian)::

    [uint32 payload length][uint32 CRC32 of payload][JSON payload bytes]

The codec is deliberately dependency free so the project runs on a stock
Python 3 interpreter.  A torn tail (a crash while appending a frame) is
reported as :class:`TornTail` instead of being silently skipped.
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass
from typing import Any

HEADER_SIZE = 8
LENGTH_STRUCT = struct.Struct(">I")
HEADER_STRUCT = struct.Struct(">II")
MAX_PAYLOAD = 64 * 1024 * 1024


class FrameError(Exception):
    """Base class for frame decoding problems."""


class TornTail(FrameError):
    """The log ends with a partial frame (crash during append)."""

    def __init__(self, offset: int, have: int, need: int):
        super().__init__(f"torn tail at frame {offset}: have {have} bytes, need {need}")
        self.offset = offset
        self.have = have
        self.need = need


class CorruptFrame(FrameError):
    """A complete frame failed its CRC or payload validation."""


def encode_frame(payload: dict[str, Any]) -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(body) > MAX_PAYLOAD:
        raise ValueError(f"payload too large: {len(body)} bytes")
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return HEADER_STRUCT.pack(len(body), crc) + body


@dataclass(frozen=True)
class DecodedFrame:
    index: int
    payload: dict[str, Any]
    frame_start: int
    frame_end: int


def decode_header(header: bytes) -> tuple[int, int]:
    if len(header) < HEADER_SIZE:
        raise TornTail(-1, len(header), HEADER_SIZE)
    length, crc = HEADER_STRUCT.unpack(header)
    if length > MAX_PAYLOAD:
        raise CorruptFrame(f"implausible payload length {length}")
    return length, crc


def decode_frame(index: int, header: bytes, body: bytes) -> DecodedFrame:
    length, expected_crc = decode_header(header)
    if len(body) < length:
        raise TornTail(index, len(body), length)
    payload_bytes = body[:length]
    actual_crc = zlib.crc32(payload_bytes) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise CorruptFrame(f"CRC mismatch at frame {index}")
    try:
        payload = json.loads(payload_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CorruptFrame(f"invalid JSON at frame {index}: {exc}") from exc
    if not isinstance(payload, dict):
        raise CorruptFrame(f"frame {index} payload is not a JSON object")
    return DecodedFrame(index=index, payload=payload, frame_start=0, frame_end=HEADER_SIZE + length)
