"""Write-ahead log with group commit and crash recovery.

Durability rule: ``DurableLog.append`` only returns after the frame has been
written to a segment file and ``fsync``'d.  A record whose append returned is
therefore guaranteed to survive ``kill -9`` / power loss.

On-disk frame layout (little endian)::

    magic        4 bytes  b"DLG1"
    payload_len  uint32   length of the JSON envelope in bytes
    crc32        uint32   zlib.crc32 of the envelope
    envelope     payload_len bytes, UTF-8 JSON: {"id": int, "data": str}

A torn tail (partial header, truncated payload or CRC mismatch in the last
segment) is discarded during recovery: it can only belong to writes that were
never acknowledged because the acknowledgement happens strictly after fsync.
"""

from __future__ import annotations

import json
import os
import struct
import threading
import zlib

MAGIC = b"DLG1"
HEADER = struct.Struct("<4sII")
HEADER_SIZE = HEADER.size
SEGMENT_PREFIX = "segment-"
SEGMENT_SUFFIX = ".log"
MAX_PAYLOAD_BYTES = 16 * 1024 * 1024


class LogCorruptionError(RuntimeError):
    """Raised when a sealed (non-tail) segment fails frame validation."""


class _TornFrame(Exception):
    """Raised internally when the last segment ends with a partial frame."""


def segment_path(data_dir: str, seq: int) -> str:
    return os.path.join(
        data_dir, f"{SEGMENT_PREFIX}{seq:010d}{SEGMENT_SUFFIX}"
    )


def list_segments(data_dir: str) -> list[tuple[int, str]]:
    segments: list[tuple[int, str]] = []
    for name in os.listdir(data_dir):
        if not (
            name.startswith(SEGMENT_PREFIX) and name.endswith(SEGMENT_SUFFIX)
        ):
            continue
        middle = name[len(SEGMENT_PREFIX) : -len(SEGMENT_SUFFIX)]
        if middle.isdigit():
            segments.append((int(middle), os.path.join(data_dir, name)))
    segments.sort()
    return segments


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _read_frame(reader) -> tuple[bytes, int] | None:
    """Read one frame from a buffered binary file.

    Returns ``(envelope_bytes, frame_len)``, ``None`` at clean EOF, or raises
    ``_TornFrame`` for an incomplete/invalid frame at the tail of the file.
    """
    header = reader.read(HEADER_SIZE)
    if not header:
        return None
    if len(header) < HEADER_SIZE:
        raise _TornFrame("truncated frame header")
    magic, payload_len, expected_crc = HEADER.unpack(header)
    if magic != MAGIC:
        raise _TornFrame("bad frame magic")
    envelope = reader.read(payload_len)
    if len(envelope) < payload_len:
        raise _TornFrame("truncated frame payload")
    if (zlib.crc32(envelope) & 0xFFFFFFFF) != expected_crc:
        raise _TornFrame("crc mismatch")
    return envelope, HEADER_SIZE + payload_len


def _encode_envelope(record_id: int, payload: bytes) -> bytes:
    # latin-1 maps arbitrary bytes 1:1 onto Unicode codepoints U+0000..U+00FF,
    # so JSON round-tripping stays lossless without a base64 size penalty.
    document = {"id": record_id, "data": payload.decode("latin-1")}
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    )


def _decode_envelope(envelope: bytes) -> tuple[int, bytes]:
    document = json.loads(envelope.decode("utf-8"))
    return int(document["id"]), str(document["data"]).encode("latin-1")


def _build_frame(record_id: int, payload: bytes) -> bytes:
    envelope = _encode_envelope(record_id, payload)
    header = HEADER.pack(
        MAGIC, len(envelope), zlib.crc32(envelope) & 0xFFFFFFFF
    )
    return header + envelope


class DurableLog:
    """Durable append-only log.

    All writes are serialised through one background thread that performs
    group commit: every append is written immediately and flushed with
    ``fsync``; appends arriving while an fsync is in flight share the next
    flush instead of forcing one flush per record.
    """

    def __init__(
        self,
        data_dir: str,
        segment_bytes: int = 64 * 1024 * 1024,
        max_pending: int = 4096,
    ) -> None:
        if segment_bytes < 1024 * 1024:
            raise ValueError("segment_bytes must be >= 1 MiB")
        self.data_dir = data_dir
        self.segment_bytes = segment_bytes
        self.max_pending = max_pending

        os.makedirs(data_dir, exist_ok=True)
        _fsync_dir(data_dir)

        self._lock = threading.Condition()
        self._pending: list[tuple[int, threading.Event, object, bytes]] = []
        self._closed = False
        self._fatal: BaseException | None = None
        self._record_count = 0
        self._next_id = 0

        self.recovery = self._recover()

        self._active_seq = self.recovery["active_segment"]
        self._active_path = segment_path(data_dir, self._active_seq)
        self._active_size = self.recovery["active_segment_bytes"]
        self._active_file = open(self._active_path, "ab", buffering=0)

        self._thread = threading.Thread(
            target=_group_commit_loop,
            args=(self,),
            name="durlog-commit",
            daemon=False,
        )
        self._thread.start()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def append(self, payload: bytes) -> int:
        """Durably append one record and return its monotonic id.

        Blocks until the record is fsync'd.  A returned id is guaranteed to
        be readable after any subsequent crash, including ``SIGKILL``.
        """
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise TypeError("payload must be bytes-like")
        payload = bytes(payload)
        if len(payload) > MAX_PAYLOAD_BYTES:
            raise ValueError(
                f"payload exceeds {MAX_PAYLOAD_BYTES} bytes"
            )
        done = threading.Event()
        with self._lock:
            if self._fatal is not None:
                raise RuntimeError("log failed") from self._fatal
            if self._closed:
                raise RuntimeError("log is closed")
            while (
                len(self._pending) >= self.max_pending
                and self._fatal is None
                and not self._closed
            ):
                self._lock.wait()
            if self._fatal is not None:
                raise RuntimeError("log failed") from self._fatal
            if self._closed:
                raise RuntimeError("log is closed")
            record_id = self._next_id
            self._next_id += 1
            slot: list[object] = [None]
            self._pending.append((record_id, done, slot, payload))
            self._lock.notify_all()
        done.wait()
        if slot[0] is not None:
            raise slot[0]
        return record_id

    def scan(self):
        """Yield ``(record_id, payload)`` for every durable record in order."""
        for _seq, path in list_segments(self.data_dir):
            with open(path, "rb", buffering=1024 * 1024) as reader:
                while True:
                    try:
                        frame = _read_frame(reader)
                    except _TornFrame:
                        # Concurrent append to the active segment: the tail is
                        # not a complete frame yet, so scanning stops here.
                        break
                    if frame is None:
                        break
                    envelope, _frame_len = frame
                    yield _decode_envelope(envelope)

    def stats(self) -> dict:
        with self._lock:
            return {
                "record_count": self._record_count,
                "next_id": self._next_id,
                "pending": len(self._pending),
                "active_segment": self._active_seq,
                "active_segment_bytes": self._active_size,
            }

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._lock.notify_all()
        self._thread.join()
        with self._lock:
            if self._fatal is None:
                os.fsync(self._active_file.fileno())
        self._active_file.close()

    def _rotate_segment(self) -> None:
        """Close the active segment and open the next one (commit thread)."""
        os.fsync(self._active_file.fileno())
        self._active_file.close()
        next_seq = self._active_seq + 1
        next_path = segment_path(self.data_dir, next_seq)
        self._active_seq = next_seq
        self._active_path = next_path
        self._active_size = 0
        self._active_file = open(next_path, "ab", buffering=0)
        # fsync the directory so the new segment entry itself is durable.
        _fsync_dir(self.data_dir)

    def _write_batch(self, batch) -> None:
        """Durably write one group of pending frames (commit thread)."""
        for record_id, _done, slot, payload in batch:
            frame = _build_frame(record_id, payload)
            if (
                self._active_size > 0
                and self._active_size + len(frame) > self.segment_bytes
            ):
                self._rotate_segment()
            try:
                self._active_file.write(frame)
            except BaseException as exc:
                slot[0] = exc
                raise
            self._active_size += len(frame)
        os.fsync(self._active_file.fileno())

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def _recover(self) -> dict:
        segments = list_segments(self.data_dir)
        record_count = 0
        max_id = -1
        active_seq = 0
        active_segment_bytes = 0
        discarded_frames = 0

        for index, (seq, path) in enumerate(segments):
            is_last = index == len(segments) - 1
            valid_offset = 0
            segment_records = 0
            with open(path, "rb", buffering=1024 * 1024) as reader:
                while True:
                    try:
                        frame = _read_frame(reader)
                    except _TornFrame as exc:
                        if not is_last:
                            raise LogCorruptionError(
                                f"corruption in sealed segment {path}: {exc}"
                            ) from exc
                        break
                    if frame is None:
                        break
                    envelope, frame_len = frame
                    record_id, _payload = _decode_envelope(envelope)
                    if record_id <= max_id:
                        raise LogCorruptionError(
                            f"non-monotonic record id {record_id} in {path}"
                        )
                    max_id = record_id
                    valid_offset += frame_len
                    segment_records += 1
            actual_size = os.path.getsize(path)
            if is_last and actual_size != valid_offset:
                # Drop the torn tail in place so later appends stay aligned.
                with open(path, "r+b", buffering=0) as writer:
                    writer.truncate(valid_offset)
                    os.fsync(writer.fileno())
                discarded_frames = 1
                active_segment_bytes = valid_offset
            elif actual_size != valid_offset:
                raise LogCorruptionError(
                    f"unexpected trailing bytes in sealed segment {path}"
                )
            else:
                active_segment_bytes = actual_size
            record_count += segment_records
            active_seq = seq

        if not segments:
            active_seq = 0
            active_path = segment_path(self.data_dir, 0)
            open(active_path, "ab", buffering=0).close()
            _fsync_dir(self.data_dir)
            active_segment_bytes = 0

        self._record_count = record_count
        self._next_id = max_id + 1
        return {
            "segments": len(segments),
            "records": record_count,
            "active_segment": active_seq,
            "active_segment_bytes": active_segment_bytes,
            "discarded_torn_tail": discarded_frames,
        }

def _group_commit_loop(log: DurableLog) -> None:
    """Drain the pending queue in fsync-batched groups."""
    while True:
        with log._lock:
            while not log._pending and not log._closed:
                log._lock.wait()
            if log._closed and not log._pending:
                return
            batch = log._pending
            log._pending = []

        try:
            log._write_batch(batch)
        except BaseException as exc:  # pragma: no cover - disk failure path
            for _record_id, done, slot, _payload in batch:
                if slot[0] is None:
                    slot[0] = exc
                done.set()
            with log._lock:
                log._fatal = exc
                log._lock.notify_all()
            return

        for _record_id, done, slot, _payload in batch:
            done.set()
        with log._lock:
            log._record_count += len(batch)
            log._lock.notify_all()
