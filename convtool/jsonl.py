"""Streaming JSON Lines reader/writer with byte-accurate offsets.

The reader yields ``(offset, raw_line)`` where ``offset`` is the source byte
position of the first byte of the line and ``raw_line`` includes its line
ending.  Summing line lengths gives contiguous offsets, which is what the RCF
checkpoint boundaries record for crash resume.
"""

from __future__ import annotations

import json
import os
from typing import Any, BinaryIO, Iterator


class JsonlFormatError(ValueError):
    def __init__(self, line_number: int, offset: int, reason: str) -> None:
        super().__init__(f"invalid JSONL at line {line_number} (offset {offset}): {reason}")
        self.line_number = line_number
        self.offset = offset


def iter_lines(fileobj: BinaryIO, start_offset: int = 0) -> Iterator[tuple[int, bytes]]:
    """Yield ``(offset, raw_line)`` for every line of an open binary file."""
    if start_offset:
        fileobj.seek(start_offset)
    offset = start_offset
    while True:
        raw = fileobj.readline()
        if raw == b"":
            return
        yield offset, raw
        offset += len(raw)


def parse_record(raw_line: bytes, line_number: int, offset: int) -> Any:
    try:
        # json.loads accepts bytes and the Python JSON dialect extensions
        # (NaN / Infinity / -Infinity), whose exact float bits the RCF codec
        # preserves.
        return json.loads(raw_line)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise JsonlFormatError(line_number, offset, str(exc)) from exc


def is_blank(raw_line: bytes) -> bool:
    return not raw_line.strip()


def dumps_record(record: Any) -> bytes:
    """Compact, always-ASCII JSONL line.

    ``ensure_ascii=True`` keeps the output valid strict JSON for every
    string (non-ASCII and lone surrogates become ``\\uXXXX`` escapes) while
    the RCF round trip restores the exact Python string.  ``allow_nan``
    preserves the Python JSON dialect float tokens.
    """
    text = json.dumps(
        record,
        ensure_ascii=True,
        separators=(",", ":"),
        allow_nan=True,
    )
    return (text + "\n").encode("ascii")


def file_size(path: str) -> int:
    return os.path.getsize(path)


def stat_ns(path: str) -> tuple[int, int]:
    st = os.stat(path)
    return st.st_size, st.st_mtime_ns
