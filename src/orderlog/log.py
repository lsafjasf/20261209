"""Append-only durable event log with torn-tail-tolerant framing.

Frame layout (big-endian)::

    [4-byte payload length][4-byte CRC32 of payload][payload JSON bytes]

Durability and crash rules:
  * ``append_many`` writes a whole batch then issues a single ``fsync``; every
    event handed back as durable is on platter before the caller applies it.
  * On open, the log is scanned frame by frame. A frame that is truncated or
    fails its CRC (the torn tail left by a crash mid-write) stops the scan and
    is physically truncated away, while every preceding valid frame survives.
  * ``clear`` releases the whole log only after a checkpoint has durably
    captured the full state; it rewrites via a temp file + fsync + atomic
    rename, so a crash can never lose information that has no other home.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from pathlib import Path

from .event import Event

_HEADER = struct.Struct(">II")


class CorruptFrame(Exception):
    """Raised when a frame cannot be decoded; the scanner treats it as tail."""


def encode_event(event: Event) -> bytes:
    payload = json.dumps(
        [event.event_id, event.key, event.version, event.value],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    checksum = zlib.crc32(payload)
    return _HEADER.pack(len(payload), checksum) + payload


def decode_frame(raw: bytes) -> Event:
    if len(raw) < _HEADER.size:
        raise CorruptFrame("frame shorter than header")
    length, checksum = _HEADER.unpack_from(raw, 0)
    payload = raw[_HEADER.size : _HEADER.size + length]
    if len(payload) != length:
        raise CorruptFrame("truncated payload")
    if zlib.crc32(payload) != checksum:
        raise CorruptFrame("crc mismatch")
    event_id, key, version, value = json.loads(payload.decode("utf-8"))
    return Event(event_id=event_id, key=key, version=version, value=value)


class DurableLog:
    def __init__(self, path: str | os.PathLike) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._recover_torn_tail()
        self._fh = open(self._path, "ab")

    def _recover_torn_tail(self) -> int:
        """Scan the log, truncating any invalid trailing frame. Returns events."""
        if not self._path.exists():
            return 0
        raw = self._path.read_bytes()
        offset = 0
        valid_end = 0
        while offset < len(raw):
            if len(raw) - offset < _HEADER.size:
                break
            length, _checksum = _HEADER.unpack_from(raw, offset)
            frame_end = offset + _HEADER.size + length
            if frame_end > len(raw):
                break
            try:
                decode_frame(raw[offset:frame_end])
            except CorruptFrame:
                break
            offset = frame_end
            valid_end = frame_end
        if valid_end != len(raw):
            with open(self._path, "r+b") as fh:
                fh.truncate(valid_end)
                fh.flush()
                os.fsync(fh.fileno())
        return valid_end

    def append_many(self, events: list[Event]) -> None:
        if not events:
            return
        blob = b"".join(encode_event(event) for event in events)
        self._fh.write(blob)
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def append(self, event: Event) -> None:
        self.append_many([event])

    def read_all(self) -> list[Event]:
        raw = self._path.read_bytes()
        events: list[Event] = []
        offset = 0
        while offset < len(raw):
            length, _checksum = _HEADER.unpack_from(raw, offset)
            frame_end = offset + _HEADER.size + length
            events.append(decode_frame(raw[offset:frame_end]))
            offset = frame_end
        return events

    def clear(self) -> None:
        """Atomically drop every frame.

        Used only after a checkpoint has durably captured the full current
        state (including the complete ``seen`` set), so the information is no
        longer needed in the log. Implemented as temp-file + fsync + rename to
        stay crash-safe: a crash leaves either the old log or the empty one.
        """
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        with open(tmp, "wb") as fh:
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self._path)
        self._fh.close()
        self._fh = open(self._path, "ab")

    def size_bytes(self) -> int:
        return self._path.stat().st_size if self._path.exists() else 0

    def close(self) -> None:
        if not self._fh.closed:
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._fh.close()

    def __enter__(self) -> "DurableLog":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
