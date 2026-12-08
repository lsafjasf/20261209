"""Crash-safe, bounded write-ahead log with group commit.

Frame format (matching the acceptance artifact produced by the previous
implementation)::

    uint32 big-endian payload length
    payload (UTF-8 JSON)

The last incomplete frame in the last segment is a torn tail and is ignored
on recovery.  A record is acknowledged to its caller only after the frame and
its segment have been ``fsync``'d.

Logical records are JSON objects.  The queue uses three operations:

``enqueue``  a task was accepted (id, size, spool path, timestamp)
``ack``      a task finished (id, digest, timestamp)
``snap``     complete compacted state; all older segments are removed only
             after this record is durable

The log deliberately stores metadata only.  Task bytes live in the spool
directory, so a 4 GiB workload cannot make the WAL or the process heap grow
without bound.
"""

from __future__ import annotations

import json
import os
import struct
import threading
import time

SEGMENT_PREFIX = "seg-"
SEGMENT_SUFFIX = ".wal"
MAX_RECORD_BYTES = 64 * 1024 * 1024


def segment_path(data_dir: str, seq: int) -> str:
    return os.path.join(data_dir, f"{SEGMENT_PREFIX}{seq:06d}{SEGMENT_SUFFIX}")


def list_segments(data_dir: str) -> list[tuple[int, str]]:
    result: list[tuple[int, str]] = []
    try:
        names = os.listdir(data_dir)
    except FileNotFoundError:
        return result
    for name in names:
        if not (name.startswith(SEGMENT_PREFIX) and name.endswith(SEGMENT_SUFFIX)):
            continue
        middle = name[len(SEGMENT_PREFIX) : -len(SEGMENT_SUFFIX)]
        if middle.isdigit():
            result.append((int(middle), os.path.join(data_dir, name)))
    result.sort()
    return result


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def scan_segments(data_dir: str):
    """Yield every valid record, stopping at the first torn/corrupt tail."""
    for seq, path in list_segments(data_dir):
        try:
            stream = open(path, "rb", buffering=1024 * 1024)
        except OSError:
            continue
        with stream:
            while True:
                header = stream.read(4)
                if not header:
                    break
                if len(header) < 4:
                    break
                (length,) = struct.unpack(">I", header)
                if length > MAX_RECORD_BYTES:
                    break
                payload = stream.read(length)
                if len(payload) < length:
                    break
                try:
                    document = json.loads(payload.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    break
                yield seq, document


def _encode(document: dict) -> bytes:
    payload = json.dumps(
        document, ensure_ascii=False, separators=(",", ":")
    ).encode("utf-8")
    if len(payload) > MAX_RECORD_BYTES:
        raise ValueError("WAL record too large")
    return struct.pack(">I", len(payload)) + payload


def recover_records(data_dir: str) -> list[dict]:
    """Read all intact WAL records in order."""
    return [document for _seq, document in scan_segments(data_dir)]


class _Append:
    __slots__ = ("payload", "event", "slot", "snapshot", "records", "at")

    def __init__(self, payload: bytes, snapshot: bool, records: int):
        self.payload = payload
        self.event = threading.Event()
        self.slot: list[object] = [None]
        self.snapshot = snapshot
        self.records = records
        self.at = time.monotonic()


class WAL:
    """Group-committed write-ahead log.

    Appenders are serialised onto one background writer.  A batch reaches the
    disk together; one ``fsync`` covers every record in the batch.  The
    acknowledgement returned by :meth:`append` means the frame survived
    ``SIGKILL`` and power loss.
    """

    def __init__(
        self,
        data_dir: str,
        *,
        segment_bytes: int = 16 * 1024 * 1024,
        max_pending: int = 8192,
    ) -> None:
        if segment_bytes < 1024 * 1024:
            raise ValueError("segment_bytes must be at least 1 MiB")
        self.data_dir = data_dir
        self.segment_bytes = segment_bytes
        self.max_pending = max_pending
        os.makedirs(data_dir, exist_ok=True)
        _fsync_dir(data_dir)

        segments = list_segments(data_dir)
        if segments:
            self._active_seq = max(seq for seq, _path in segments)
            self._active_path = segment_path(data_dir, self._active_seq)
            self._active_size = os.path.getsize(self._active_path)
        else:
            self._active_seq = 0
            self._active_path = segment_path(data_dir, 0)
            self._active_size = 0
        self._active_file = open(self._active_path, "ab", buffering=0)

        self._cond = threading.Condition()
        self._pending: list[_Append] = []
        self._closed = False
        self._fatal: BaseException | None = None
        self._records = 0
        self._flushes = 0
        self._flush_ms = 0.0
        self._flush_samples: list[float] = []
        self._writer = threading.Thread(
            target=self._writer_loop, name="wal-commit", daemon=False
        )
        self._writer.start()

    # ------------------------------------------------------------------
    def append(self, document: dict, *, snapshot: bool = False) -> None:
        """Durably append one logical record and return after ``fsync``."""
        payload = _encode(document)
        item = _Append(payload, snapshot, 1)
        with self._cond:
            if self._fatal is not None:
                raise RuntimeError("WAL failed") from self._fatal
            if self._closed:
                raise RuntimeError("WAL is closed")
            while (
                len(self._pending) >= self.max_pending
                and self._fatal is None
                and not self._closed
            ):
                self._cond.wait()
            if self._fatal is not None:
                raise RuntimeError("WAL failed") from self._fatal
            if self._closed:
                raise RuntimeError("WAL is closed")
            self._pending.append(item)
            self._cond.notify_all()
        item.event.wait()
        if item.slot[0] is not None:
            raise item.slot[0]  # type: ignore[misc]

    def snapshot(self, document: dict) -> None:
        document = dict(document)
        document["op"] = "snap"
        self.append(document, snapshot=True)

    # ------------------------------------------------------------------
    def _writer_loop(self) -> None:
        batch: list[_Append] = []
        try:
            while True:
                with self._cond:
                    while not self._pending and not self._closed:
                        self._cond.wait()
                    if not self._pending and self._closed:
                        break
                    batch = self._pending[:256]
                    del self._pending[: len(batch)]
                self._commit_batch(batch)
                batch = []
        except BaseException as exc:  # pragma: no cover - disk failure
            with self._cond:
                self._fatal = exc
                pending = list(self._pending)
                self._pending.clear()
                self._cond.notify_all()
            for item in batch + pending:
                item.slot[0] = exc
                item.event.set()
        finally:
            try:
                self._active_file.flush()
                os.fsync(self._active_file.fileno())
            except OSError:
                pass
            finally:
                self._active_file.close()

    def _commit_batch(self, batch: list[_Append]) -> None:
        dirty: list[_Append] = []
        for item in batch:
            if item.snapshot:
                if dirty:
                    self._flush(dirty)
                    dirty = []
                self._rotate()
                self._write(item.payload)
                self._flush([item])
                self._remove_segments_before(self._active_seq)
            else:
                self._write(item.payload)
                dirty.append(item)
                if self._active_size >= self.segment_bytes:
                    if dirty:
                        self._flush(dirty)
                        dirty = []
                    self._rotate()
        if dirty:
            self._flush(dirty)

    def _write(self, payload: bytes) -> None:
        self._active_file.write(payload)
        self._active_size += len(payload)

    def _flush(self, items: list[_Append]) -> None:
        started = time.perf_counter()
        self._active_file.flush()
        os.fsync(self._active_file.fileno())
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        with self._cond:
            self._records += sum(item.records for item in items)
            self._flushes += 1
            self._flush_ms += elapsed_ms
            self._flush_samples.append(elapsed_ms)
            if len(self._flush_samples) > 65536:
                del self._flush_samples[:32768]
        for item in items:
            item.slot[0] = None
            item.event.set()

    def _rotate(self) -> None:
        self._active_file.close()
        self._active_seq += 1
        self._active_path = segment_path(self.data_dir, self._active_seq)
        self._active_size = 0
        self._active_file = open(self._active_path, "ab", buffering=0)
        _fsync_dir(self.data_dir)

    def _remove_segments_before(self, seq: int) -> None:
        for old_seq, path in list_segments(self.data_dir):
            if old_seq >= seq:
                continue
            try:
                os.unlink(path)
            except OSError:
                pass
        _fsync_dir(self.data_dir)

    # ------------------------------------------------------------------
    def stats(self) -> dict:
        with self._cond:
            samples = list(self._flush_samples)
            records = self._records
            flushes = self._flushes
            flush_ms = self._flush_ms
            pending = len(self._pending)
            fatal = None if self._fatal is None else str(self._fatal)
        total_bytes = 0
        for _seq, path in list_segments(self.data_dir):
            try:
                total_bytes += os.path.getsize(path)
            except OSError:
                pass
        return {
            "records": records,
            "flushes": flushes,
            "flush_ms": round(flush_ms, 3),
            "flush_samples": samples,
            "pending": pending,
            "bytes": total_bytes,
            "active_segment": self._active_seq,
            "fatal": fatal,
        }

    def close(self) -> None:
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._cond.notify_all()
        self._writer.join(timeout=30.0)
        with self._cond:
            if self._pending:
                exc = RuntimeError("WAL closed with pending records")
                for item in self._pending:
                    item.slot[0] = exc
                    item.event.set()
                self._pending.clear()
