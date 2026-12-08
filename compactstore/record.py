"""Record framing shared by the WAL and SSTables.

Every mutation is one immutable record carrying a globally monotonic
sequence number.  ``seq`` is the sole arbitration rule when the same key
exists in several places (memtable, several SSTables, several levels):
the record with the highest seq is the truth, everything else is
historical noise.  A tombstone is just a record with no value; it keeps
its seq, so a delete can never be undone by an older version.

Frame layout (big-endian):

    crc32(4) | key_len(4) | seq(8) | flags(1) | value_len(4) | key | value

The CRC covers every byte that follows it, so a torn write at crash time
is detected on replay instead of being silently accepted.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

FLAG_PUT = 0
FLAG_TOMBSTONE = 1

# key_len(4) | seq(8) | flags(1) | value_len(4) = 17 bytes
HEADER = struct.Struct(">IQBI")


@dataclass(frozen=True, slots=True)
class Record:
    key: bytes
    seq: int
    flags: int
    value: bytes = b""

    @property
    def is_tombstone(self) -> bool:
        return self.flags == FLAG_TOMBSTONE


def encode_record(record: Record) -> bytes:
    body = HEADER.pack(
        len(record.key),
        record.seq,
        record.flags,
        len(record.value),
    ) + record.key + record.value
    crc = zlib.crc32(body)
    return struct.pack(">I", crc) + body


def _read_exact(buf: bytes, offset: int, size: int) -> bytes:
    end = offset + size
    if end > len(buf):
        raise EOFError("truncated frame")
    return buf[offset:end]


def decode_record(buf: bytes, offset: int) -> tuple[Record, int]:
    """Decode one frame at ``offset``; return (record, next_offset).

    A short read (torn tail after a crash) raises ``EOFError`` and a CRC
    mismatch raises ``CorruptRecordError``; callers treat both as the end
    of the durable log.
    """
    from .errors import CorruptRecordError

    raw_crc = _read_exact(buf, offset, 4)
    (crc,) = struct.unpack(">I", raw_crc)
    header = _read_exact(buf, offset + 4, HEADER.size)
    key_len, seq, flags, value_len = HEADER.unpack(header)
    payload = _read_exact(buf, offset + 4 + HEADER.size, key_len + value_len)
    body = header + payload
    if zlib.crc32(body) != crc:
        raise CorruptRecordError("record CRC mismatch")
    key = payload[:key_len]
    value = payload[key_len:]
    return (
        Record(key=key, seq=seq, flags=flags, value=value),
        offset + 4 + len(body),
    )


HEADER_SIZE = 4 + HEADER.size
