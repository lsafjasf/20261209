"""Binary record, segment-index, and WAL encodings.

All integers are little-endian.  A record carries its own CRC so a torn or
corrupted record cannot silently become a query result.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

from .errors import SegmentCorruption

SEGMENT_MAGIC = b"MERGEKV1"
FOOTER_MAGIC = b"MIDX0001"

# key_len, value_len, seq, flags
RECORD_PREFIX = struct.Struct("<IIQB")
RECORD_CRC = struct.Struct("<I")
# file offset, record size, key length
INDEX_ENTRY = struct.Struct("<QII")
FOOTER = struct.Struct("<8sQQQI")

WAL_PREFIX = struct.Struct("<QIBI")
WAL_CRC = struct.Struct("<I")

TOMBSTONE = 0x01


@dataclass(frozen=True, slots=True)
class Entry:
    seq: int
    value: bytes | None

    @property
    def is_tombstone(self) -> bool:
        return self.value is None


def record_crc(prefix: bytes, key: bytes, value: bytes) -> int:
    crc = zlib.crc32(prefix)
    crc = zlib.crc32(key, crc)
    return zlib.crc32(value, crc) & 0xFFFFFFFF


def pack_record(key: bytes, entry: Entry) -> bytes:
    flags = TOMBSTONE if entry.value is None else 0
    value = b"" if entry.value is None else entry.value
    prefix = RECORD_PREFIX.pack(len(key), len(value), entry.seq, flags)
    crc = record_crc(prefix, key, value)
    return prefix + key + value + RECORD_CRC.pack(crc)


def unpack_record(data: bytes, pos: int = 0) -> tuple[bytes, Entry, int]:
    if pos + RECORD_PREFIX.size > len(data):
        raise SegmentCorruption("truncated record header")
    key_len, value_len, seq, flags = RECORD_PREFIX.unpack_from(data, pos)
    start = pos + RECORD_PREFIX.size
    end = start + key_len + value_len
    crc_pos = end
    if crc_pos + RECORD_CRC.size > len(data):
        raise SegmentCorruption("truncated record payload")
    key = data[start : start + key_len]
    value_bytes = data[start + key_len : end]
    (crc,) = RECORD_CRC.unpack_from(data, crc_pos)
    prefix = data[pos : start]
    if record_crc(prefix, key, value_bytes) != crc:
        raise SegmentCorruption(f"record checksum mismatch for seq {seq}")
    if seq <= 0:
        raise SegmentCorruption("record sequence must be positive")
    value = None if flags & TOMBSTONE else value_bytes
    return key, Entry(seq, value), crc_pos + RECORD_CRC.size


def pack_wal_record(key: bytes, entry: Entry) -> bytes:
    flags = TOMBSTONE if entry.value is None else 0
    value = b"" if entry.value is None else entry.value
    body = WAL_PREFIX.pack(entry.seq, flags, len(key), len(value))
    payload = key + value
    crc = zlib.crc32(body + payload) & 0xFFFFFFFF
    return body + payload + WAL_CRC.pack(crc)


def unpack_wal_record(data: bytes, pos: int = 0) -> tuple[bytes, Entry, int]:
    if pos + WAL_PREFIX.size > len(data):
        raise SegmentCorruption("truncated WAL header")
    seq, flags, key_len, value_len = WAL_PREFIX.unpack_from(data, pos)
    start = pos + WAL_PREFIX.size
    end = start + key_len + value_len
    crc_pos = end
    if crc_pos + WAL_CRC.size > len(data):
        raise SegmentCorruption("truncated WAL payload")
    key = data[start : start + key_len]
    value_bytes = data[start + key_len : end]
    (crc,) = WAL_CRC.unpack_from(data, crc_pos)
    if zlib.crc32(data[pos:crc_pos]) & 0xFFFFFFFF != crc:
        raise SegmentCorruption(f"WAL checksum mismatch for seq {seq}")
    if seq <= 0:
        raise SegmentCorruption("WAL sequence must be positive")
    value = None if flags & TOMBSTONE else value_bytes
    return key, Entry(seq, value), crc_pos + WAL_CRC.size

