"""Binary frame codec and strict log scanner.

On-disk layout (all integers little-endian)::

    fixed header (30 bytes)
        magic            4 bytes  b"PL01"
        version          u8       format version (1)
        flags            u8       reserved flags (0)
        frame_seq        u64      1-based contiguous frame sequence
        first_record_seq u64      global 1-based sequence of record 0
        record_count     u32      number of records in the batch
        payload_bytes    u32      sum of record payload lengths
    header_crc          u32      CRC32 over the 30 header bytes
    record section               for every record: u32 length + payload
    frame_crc           u32      CRC32 over header(34) + record section

The fixed per-frame overhead is exactly 38 bytes (30 + 4 header CRC +
4 frame CRC); every record additionally costs its 4-byte length prefix.
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass, field

from .errors import ChecksumError, FrameFormatError, SequenceGapError, DuplicateSequenceError

MAGIC = b"PL01"
FORMAT_VERSION = 1

HEADER_FIELDS_SIZE = 30
HEADER_SIZE = 34  # fields + header_crc
TRAILER_CRC_SIZE = 4
FRAME_OVERHEAD = HEADER_SIZE + TRAILER_CRC_SIZE  # 38

_HEADER_STRUCT = struct.Struct("<4sBBQQII")
_U32 = struct.Struct("<I")
_U64 = struct.Struct("<Q")

assert _HEADER_STRUCT.size == HEADER_FIELDS_SIZE


@dataclass(frozen=True)
class Frame:
    """One decoded batch frame."""

    frame_seq: int
    first_record_seq: int
    records: tuple[bytes, ...]
    flags: int = 0
    start: int = 0
    end: int = 0

    @property
    def record_count(self) -> int:
        return len(self.records)

    @property
    def last_record_seq(self) -> int:
        return self.first_record_seq + len(self.records) - 1

    @property
    def encoded_size(self) -> int:
        payload = sum(len(record) for record in self.records)
        return FRAME_OVERHEAD + 4 * len(self.records) + payload


@dataclass
class ScanResult:
    """Result of scanning a log image."""

    frames: list[Frame] = field(default_factory=list)
    valid_end: int = 0
    torn_start: int | None = None
    torn_reason: str | None = None
    truncated_bytes: int = 0

    @property
    def frame_count(self) -> int:
        return len(self.frames)

    @property
    def record_count(self) -> int:
        return sum(frame.record_count for frame in self.frames)

    @property
    def next_frame_seq(self) -> int:
        return self.frames[-1].frame_seq + 1 if self.frames else 1

    @property
    def next_record_seq(self) -> int:
        return self.record_count + 1

    def contracts(self) -> dict[str, int]:
        """Return the sequence contract counters for the scanned frames."""
        duplicates = 0
        gaps = 0
        expected_frame = 1
        expected_record = 1
        seen_frame: set[int] = set()
        for frame in self.frames:
            if frame.frame_seq in seen_frame:
                duplicates += 1
            seen_frame.add(frame.frame_seq)
            if frame.frame_seq != expected_frame:
                gaps += 1
            expected_frame = frame.frame_seq + 1
            if frame.first_record_seq != expected_record:
                gaps += 1
            expected_record = frame.last_record_seq + 1
        return {"duplicate_sequences": duplicates, "sequence_gaps": gaps}


def encode_frame(
    frame_seq: int,
    first_record_seq: int,
    records: list[bytes] | tuple[bytes, ...],
    *,
    flags: int = 0,
) -> bytes:
    """Serialize one batch frame.

    Sequence numbers are supplied by the log so that allocation and
    encoding stay on the same serialization path.
    """
    if not records:
        raise FrameFormatError("cannot encode a frame without records")
    if frame_seq < 1 or first_record_seq < 1:
        raise FrameFormatError("sequence numbers must be 1-based")
    if len(records) > 0xFFFFFFFF:
        raise FrameFormatError("too many records in one frame")
    payload_bytes = sum(len(record) for record in records)
    if payload_bytes > 0xFFFFFFFF:
        raise FrameFormatError("batch payload too large")
    if not 0 <= flags <= 0xFF:
        raise FrameFormatError("flags must fit in u8")

    header_fields = _HEADER_STRUCT.pack(
        MAGIC,
        FORMAT_VERSION,
        flags,
        frame_seq,
        first_record_seq,
        len(records),
        payload_bytes,
    )
    header_crc = zlib.crc32(header_fields) & 0xFFFFFFFF
    parts: list[bytes] = [header_fields, _U32.pack(header_crc)]
    record_section = bytearray()
    for record in records:
        record_section += _U32.pack(len(record))
        record_section += record
    frame_crc = zlib.crc32(header_fields + _U32.pack(header_crc) + bytes(record_section)) & 0xFFFFFFFF
    parts.append(bytes(record_section))
    parts.append(_U32.pack(frame_crc))
    return b"".join(parts)


def _decode_at(buf: bytes, pos: int, total_len: int) -> tuple[Frame | None, int, str | None]:
    """Decode the frame starting at ``pos``.

    Returns ``(frame, next_pos, torn_reason)``. A truncated frame yields
    ``(None, pos, reason)`` so the caller can truncate the tail. A complete
    but invalid frame raises.
    """
    if total_len - pos < HEADER_SIZE:
        return None, pos, "short header"
    magic, version, flags, frame_seq, first_seq, count, payload_bytes = _HEADER_STRUCT.unpack_from(buf, pos)
    header_crc_stored = _U32.unpack_from(buf, pos + HEADER_FIELDS_SIZE)[0]
    header_fields = buf[pos : pos + HEADER_FIELDS_SIZE]
    if magic != MAGIC:
        return None, pos, "bad magic"
    if version != FORMAT_VERSION:
        raise FrameFormatError(f"unsupported frame version {version} at offset {pos}")
    header_crc_calc = zlib.crc32(header_fields) & 0xFFFFFFFF
    if header_crc_stored != header_crc_calc:
        return None, pos, "header crc mismatch"
    if count == 0:
        raise FrameFormatError(f"empty frame at offset {pos}")

    cursor = pos + HEADER_SIZE
    records: list[bytes] = []
    for _ in range(count):
        if total_len - cursor < 4:
            return None, pos, "short record length prefix"
        (length,) = _U32.unpack_from(buf, cursor)
        cursor += 4
        if total_len - cursor < length:
            return None, pos, "short record payload"
        records.append(bytes(buf[cursor : cursor + length]))
        cursor += length

    if total_len - cursor < TRAILER_CRC_SIZE:
        return None, pos, "short frame crc"
    (frame_crc_stored,) = _U32.unpack_from(buf, cursor)
    cursor += TRAILER_CRC_SIZE
    frame_crc_calc = zlib.crc32(buf[pos : cursor - TRAILER_CRC_SIZE]) & 0xFFFFFFFF
    if frame_crc_stored != frame_crc_calc:
        raise ChecksumError(f"frame crc mismatch at offset {pos}")
    if sum(len(record) for record in records) != payload_bytes:
        raise FrameFormatError(f"payload length mismatch at offset {pos}")

    frame = Frame(
        frame_seq=frame_seq,
        first_record_seq=first_seq,
        records=tuple(records),
        flags=flags,
        start=pos,
        end=cursor,
    )
    return frame, cursor, None


def scan_bytes(buf: bytes, *, strict_sequences: bool = True) -> ScanResult:
    """Parse a complete log image, repairing nothing.

    A partial trailing frame stops the scan and is reported as
    ``torn_start``. Sequence anomalies in complete frames raise unless
    ``strict_sequences`` is False (the contract counters are still computed).
    """
    result = ScanResult(valid_end=0)
    pos = 0
    total = len(buf)
    expected_frame_seq = 1
    expected_record_seq = 1
    while pos < total:
        frame, next_pos, torn = _decode_at(buf, pos, total)
        if frame is None:
            result.torn_start = pos
            result.torn_reason = torn
            result.valid_end = pos
            result.truncated_bytes = total - pos
            break
        if strict_sequences:
            if frame.frame_seq < expected_frame_seq:
                raise DuplicateSequenceError(
                    f"duplicate frame sequence {frame.frame_seq} at offset {pos}; "
                    f"expected {expected_frame_seq}"
                )
            if frame.frame_seq > expected_frame_seq:
                raise SequenceGapError(
                    f"frame sequence gap at offset {pos}: got {frame.frame_seq}, "
                    f"expected {expected_frame_seq}"
                )
            if frame.first_record_seq != expected_record_seq:
                raise SequenceGapError(
                    f"record sequence gap at frame {frame.frame_seq}: first record "
                    f"{frame.first_record_seq}, expected {expected_record_seq}"
                )
        result.frames.append(frame)
        result.valid_end = next_pos
        expected_frame_seq = frame.frame_seq + 1
        expected_record_seq = frame.last_record_seq + 1
        pos = next_pos
    else:
        result.valid_end = total
    return result


def scan_file(path: str | object, *, strict_sequences: bool = True) -> ScanResult:
    """Read and scan a log file."""
    with open(path, "rb") as handle:
        buf = handle.read()
    return scan_bytes(buf, strict_sequences=strict_sequences)
