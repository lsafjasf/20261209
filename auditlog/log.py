"""Concurrent, crash-safe, append-only audit log.

Ordering is defined by the durable sequence number written in the file, not by
the order in which caller threads happen to run.  A single committer assigns
the sequence and writes the frame, so file order and sequence order are always
identical.  Appends are group-committed: one ``fdatasync`` makes a whole batch
durable, which keeps the append tail latency bounded under contention.
"""

from __future__ import annotations

import errno
import os
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from .frame import (
    DIGEST_SIZE, HEADER_SIZE, MAGIC, MAX_PAYLOAD, FrameError, decode_frame,
    decode_header, encode_frame,
)

_GENESIS = b"\x00" * DIGEST_SIZE


class AuditLogError(Exception):
    """Base class for audit-log errors."""


class LogLockedError(AuditLogError):
    """Another process already owns the log."""


class LogUnhealthyError(AuditLogError):
    """The log has integrity damage and will not accept new records."""


class IntegrityError(AuditLogError):
    """Scanning found damage and the caller requested strict reads."""

    def __init__(self, report: "VerificationReport"):
        super().__init__(report.summary())
        self.report = report


@dataclass(frozen=True)
class AuditRecord:
    seq: int
    timestamp_ns: int
    payload: bytes
    digest: bytes
    prev_digest: bytes
    flags: int
    offset: int
    size: int

    @property
    def checksum(self) -> str:
        return self.digest.hex()


@dataclass(frozen=True)
class AppendResult:
    seq: int
    checksum: str
    timestamp_ns: int
    durable_at_ns: int
    latency_ms: float
    batch_size: int

    def __int__(self) -> int:
        return self.seq

    def __index__(self) -> int:
        return self.seq


@dataclass(frozen=True)
class IntegrityIssue:
    kind: str
    offset: int
    seq: int | None
    detail: str

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "offset": self.offset,
            "seq": self.seq,
            "detail": self.detail,
        }


@dataclass
class VerificationReport:
    path: str
    bytes_total: int = 0
    frames_parsed: int = 0
    valid_records: int = 0
    payload_bytes: int = 0
    first_seq: int | None = None
    last_seq: int | None = None
    last_digest: bytes | None = None
    last_timestamp_ns: int | None = None
    issues: list[IntegrityIssue] = field(default_factory=list)
    unreadable_bytes: int = 0
    tail_bytes: int = 0
    tail_repaired: bool = False
    tail_backup: str | None = None

    def count(self, *kinds: str) -> int:
        return sum(1 for issue in self.issues if issue.kind in kinds)

    @property
    def checksum_failures(self) -> int:
        return self.count(
            "header_crc_mismatch", "digest_mismatch", "short_frame",
            "bad_header", "bad_magic", "bad_version", "bad_header_size",
            "payload_too_large", "bad_seq",
        )

    @property
    def sequence_failures(self) -> int:
        return self.count("sequence_gap", "sequence_out_of_order")

    @property
    def chain_failures(self) -> int:
        return self.count("hash_chain_mismatch", "genesis_mismatch")

    @property
    def corrupt(self) -> bool:
        return bool(self.checksum_failures or self.sequence_failures
                    or self.chain_failures or self.unreadable_bytes)

    @property
    def healthy(self) -> bool:
        """True when every parsed frame is valid and the tail is complete."""
        return not self.corrupt and (self.tail_bytes == 0 or self.tail_repaired)

    def summary(self) -> str:
        return (
            f"records={self.valid_records} seq={self.first_seq}..{self.last_seq} "
            f"checksum_failures={self.checksum_failures} "
            f"sequence_failures={self.sequence_failures} "
            f"chain_failures={self.chain_failures} "
            f"unreadable_bytes={self.unreadable_bytes} "
            f"tail_bytes={self.tail_bytes}"
        )

    def to_dict(self) -> dict:
        return {
            "path": self.path,
            "bytes_total": self.bytes_total,
            "frames_parsed": self.frames_parsed,
            "valid_records": self.valid_records,
            "payload_bytes": self.payload_bytes,
            "first_seq": self.first_seq,
            "last_seq": self.last_seq,
            "last_timestamp_ns": self.last_timestamp_ns,
            "last_digest": (self.last_digest.hex()
                            if self.last_digest is not None else None),
            "checksum_failures": self.checksum_failures,
            "sequence_failures": self.sequence_failures,
            "chain_failures": self.chain_failures,
            "unreadable_bytes": self.unreadable_bytes,
            "tail_bytes": self.tail_bytes,
            "tail_repaired": self.tail_repaired,
            "tail_backup": self.tail_backup,
            "healthy": self.healthy,
            "corrupt": self.corrupt,
            "issues": [issue.to_dict() for issue in self.issues],
        }


class _Pending:
    __slots__ = ("payload", "timestamp_ns", "flags", "seq", "enqueued_ns",
                 "event", "result", "error")

    def __init__(self, payload: bytes, timestamp_ns: int, flags: int):
        self.payload = payload
        self.timestamp_ns = timestamp_ns
        self.flags = flags
        self.seq = 0
        self.enqueued_ns = time.monotonic_ns()
        self.event = threading.Event()
        self.result: AppendResult | None = None
        self.error: BaseException | None = None


class _ProcessLock:
    """Exclusive advisory lock so two processes cannot interleave frames."""

    def __init__(self, path: Path):
        self._path = path
        self._fd: int | None = None

    def acquire(self) -> None:
        try:
            import fcntl
        except ImportError:  # pragma: no cover - Windows fallback
            fcntl = None
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self._path, os.O_RDWR | os.O_CREAT, 0o600)
        if fcntl is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                os.close(fd)
                if exc.errno in (errno.EACCES, errno.EAGAIN):
                    raise LogLockedError(
                        f"audit log is locked by another process: {self._path}"
                    ) from exc
                raise
        self._fd = fd

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            import fcntl
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        except (ImportError, OSError):  # pragma: no cover
            pass
        os.close(self._fd)
        self._fd = None


class AuditLog:
    """Append-only audit log with serialized order and group commit."""

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        fsync: bool = True,
        batch_size: int = 256,
        batch_window_ms: float = 1.0,
        max_batch_bytes: int = 1 << 20,
        on_corruption: str = "report",
        repair_tail: bool = True,
    ):
        if on_corruption not in ("report", "raise"):
            raise ValueError("on_corruption must be 'report' or 'raise'")
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if batch_window_ms < 0:
            raise ValueError("batch_window_ms must be non-negative")
        if max_batch_bytes < HEADER_SIZE + DIGEST_SIZE:
            raise ValueError("max_batch_bytes is too small")

        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fsync = fsync
        self._batch_size = batch_size
        self._batch_window_s = batch_window_ms / 1000.0
        self._max_batch_bytes = max_batch_bytes
        self._repair_tail = repair_tail

        self._lock = _ProcessLock(
            self.path.with_name(self.path.name + ".lock"))
        self._lock.acquire()
        self._fd: int | None = None
        self._closed = False
        self._failed: BaseException | None = None
        self._cond = threading.Condition()
        self._pending: deque[_Pending] = deque()
        self._reserved_seq = 0
        self._last_seq = 0
        self._last_digest = _GENESIS
        self._last_timestamp_ns = 0
        self._committed = 0
        self._io_lock = threading.Lock()
        self._report = VerificationReport(str(self.path))

        try:
            self._recover()
            if self._report.corrupt and on_corruption == "raise":
                raise IntegrityError(self._report)
            self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
            os.lseek(self._fd, self._last_good_end, os.SEEK_SET)
            self._writer = threading.Thread(
                target=self._writer_main, name="auditlog-committer", daemon=True)
            self._writer.start()
        except BaseException:
            self._lock.release()
            if self._fd is not None:
                os.close(self._fd)
            raise

    def _read_all_bytes(self) -> bytes:
        try:
            with open(self.path, "rb") as handle:
                return handle.read()
        except FileNotFoundError:
            return b""

    def _recover(self) -> None:
        data = self._read_all_bytes()
        report, _, last_good_end = self._scan_bytes(data, collect=False)
        self._append_blocked = report.corrupt

        if report.tail_bytes and not report.corrupt:
            if self._repair_tail:
                backup = self._backup_tail(data[last_good_end:])
                os.truncate(self.path, last_good_end)
                self._sync_directory()
                report.tail_repaired = True
                report.tail_backup = str(backup)
            else:
                self._append_blocked = True

        self._report = report
        self._last_good_end = last_good_end
        self._last_seq = report.last_seq or 0
        self._last_digest = report.last_digest or _GENESIS
        self._last_timestamp_ns = report.last_timestamp_ns or 0
        self._reserved_seq = self._last_seq

    def _backup_tail(self, tail: bytes) -> Path:
        backup = self.path.with_name(
            f"{self.path.name}.torn-{time.time_ns()}.bin")
        with open(backup, "xb") as handle:
            handle.write(tail)
            handle.flush()
            os.fsync(handle.fileno())
        return backup

    def _sync_directory(self) -> None:
        try:
            fd = os.open(self.path.parent, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _scan_bytes(
        self, data: bytes, *, collect: bool
    ) -> tuple[VerificationReport, list[AuditRecord], int]:
        report = VerificationReport(str(self.path), bytes_total=len(data))
        records: list[AuditRecord] = []
        offset = 0
        last_seq = 0
        last_digest = _GENESIS
        seen_frame = False

        while offset < len(data):
            remaining = len(data) - offset
            if remaining < HEADER_SIZE:
                report.tail_bytes = remaining
                break
            try:
                header = decode_header(data[offset:offset + HEADER_SIZE])
            except FrameError as exc:
                report.issues.append(IntegrityIssue(
                    exc.kind, offset, None, exc.detail))
                next_offset = data.find(MAGIC, offset + 1)
                if next_offset < 0:
                    report.unreadable_bytes += remaining
                    offset = len(data)
                    break
                report.unreadable_bytes += next_offset - offset
                offset = next_offset
                continue

            total = HEADER_SIZE + header.payload_len + DIGEST_SIZE
            if remaining < total:
                report.tail_bytes = remaining
                break

            report.frames_parsed += 1
            expected = 1 if not seen_frame else last_seq + 1
            if header.seq != expected:
                kind = ("sequence_out_of_order" if header.seq < expected
                        else "sequence_gap")
                report.issues.append(IntegrityIssue(
                    kind, offset, header.seq,
                    f"expected seq {expected}, found {header.seq}"))
            if not seen_frame and header.prev_digest != _GENESIS:
                report.issues.append(IntegrityIssue(
                    "genesis_mismatch", offset, header.seq,
                    "first record does not start from the genesis digest"))
            elif seen_frame and header.prev_digest != last_digest:
                report.issues.append(IntegrityIssue(
                    "hash_chain_mismatch", offset, header.seq,
                    "prev_digest does not match the previous frame"))

            stored_digest = data[
                offset + HEADER_SIZE + header.payload_len:
                offset + total]
            try:
                _, payload, digest = decode_frame(
                    data[offset:offset + total], offset)
            except FrameError as exc:
                report.issues.append(IntegrityIssue(
                    exc.kind, offset, header.seq, exc.detail))
                payload = data[
                    offset + HEADER_SIZE:
                    offset + HEADER_SIZE + header.payload_len]
                digest = stored_digest
            else:
                report.valid_records += 1
                report.payload_bytes += len(payload)
                if report.first_seq is None:
                    report.first_seq = header.seq
                if collect:
                    records.append(AuditRecord(
                        seq=header.seq,
                        timestamp_ns=header.timestamp_ns,
                        payload=payload,
                        digest=digest,
                        prev_digest=header.prev_digest,
                        flags=header.flags,
                        offset=offset,
                        size=total,
                    ))

            if report.first_seq is None:
                report.first_seq = header.seq
            report.last_seq = header.seq
            report.last_timestamp_ns = header.timestamp_ns
            report.last_digest = digest
            last_seq = header.seq
            last_digest = digest
            seen_frame = True
            offset += total

        return report, records, offset

    @staticmethod
    def _normalise_payload(payload) -> bytes:
        if isinstance(payload, str):
            data = payload.encode("utf-8")
        elif isinstance(payload, (bytes, bytearray, memoryview)):
            data = bytes(payload)
        elif isinstance(payload, dict):
            import json
            data = json.dumps(
                payload, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
        else:
            raise TypeError(
                "payload must be bytes, str, or a JSON-compatible dict")
        if len(data) > MAX_PAYLOAD:
            raise ValueError(f"payload exceeds {MAX_PAYLOAD} bytes")
        return data

    def _ensure_writable(self) -> None:
        if self._closed:
            raise AuditLogError("audit log is closed")
        if self._failed is not None:
            raise AuditLogError(f"audit log failed: {self._failed}")
        if self._append_blocked:
            raise LogUnhealthyError(self._report.summary())

    def append(
        self,
        payload,
        *,
        timestamp_ns: int | None = None,
        flags: int = 0,
    ) -> AppendResult:
        """Append one payload and return after it is committed/durable."""
        return self.append_many(
            [payload], timestamp_ns=timestamp_ns, flags=flags)[0]

    def append_many(
        self,
        payloads: Iterable,
        *,
        timestamp_ns: int | None = None,
        flags: int = 0,
    ) -> list[AppendResult]:
        """Append a group of payloads; a single group commit covers the group."""
        payload_list = [self._normalise_payload(item) for item in payloads]
        if not payload_list:
            return []
        if timestamp_ns is not None and (
                not isinstance(timestamp_ns, int)
                or not 0 <= timestamp_ns < 1 << 64):
            raise ValueError("timestamp_ns must fit in uint64")
        if not isinstance(flags, int) or not 0 <= flags < 1 << 8:
            raise ValueError("flags must fit in uint8")
        ensure_writable = self._ensure_writable
        ensure_writable()

        requests: list[_Pending] = []
        with self._cond:
            if self._closed:
                raise AuditLogError("audit log is closed")
            if self._failed is not None:
                raise AuditLogError(f"audit log failed: {self._failed}")
            if self._append_blocked:
                raise LogUnhealthyError(self._report.summary())
            for payload in payload_list:
                if timestamp_ns is None:
                    event_ts = max(time.time_ns(), self._last_timestamp_ns)
                    self._last_timestamp_ns = event_ts
                else:
                    event_ts = timestamp_ns
                self._reserved_seq += 1
                request = _Pending(payload, event_ts, flags)
                request.seq = self._reserved_seq
                self._pending.append(request)
                requests.append(request)
            self._cond.notify_all()

        for request in requests:
            if not request.event.wait(timeout=30.0):
                raise AuditLogError("timed out waiting for audit commit")
            if request.error is not None:
                raise AuditLogError(
                    f"append failed: {request.error}") from request.error
            if request.result is None:
                raise AuditLogError("append committed without a result")
        return [request.result for request in requests]

    def _write_all(self, data: bytes) -> None:
        view = memoryview(data)
        while view:
            written = os.write(self._fd, view)
            if written == 0:
                raise OSError("short write to audit log")
            view = view[written:]

    def _commit_batch(self, batch: list[_Pending]) -> None:
        prev_digest = self._last_digest
        encoded: list[tuple[_Pending, bytes, bytes]] = []
        for request in batch:
            frame, digest = encode_frame(
                request.seq, request.timestamp_ns, request.payload,
                prev_digest, request.flags)
            encoded.append((request, frame, digest))
            prev_digest = digest

        durable_at_ns = 0
        try:
            blob = b"".join(frame for _, frame, _ in encoded)
            with self._io_lock:
                self._write_all(blob)
                if self._fsync:
                    os.fdatasync(self._fd)
            durable_at_ns = time.monotonic_ns()
            with self._cond:
                self._last_seq = encoded[-1][0].seq
                self._last_digest = encoded[-1][2]
                self._committed += len(encoded)
        except BaseException as exc:
            with self._cond:
                self._failed = exc
            for request, _, _ in encoded:
                request.error = exc
                request.event.set()
            return

        for request, _, digest in encoded:
            request.result = AppendResult(
                seq=request.seq,
                checksum=digest.hex(),
                timestamp_ns=request.timestamp_ns,
                durable_at_ns=durable_at_ns,
                latency_ms=(durable_at_ns - request.enqueued_ns) / 1_000_000.0,
                batch_size=len(batch),
            )
            request.event.set()

    def _writer_main(self) -> None:
        while True:
            with self._cond:
                while not self._pending and not self._closed:
                    self._cond.wait()
                if not self._pending and self._closed:
                    return

                batch: list[_Pending] = [self._pending.popleft()]
                batch_bytes = len(batch[0].payload)
                deadline = time.monotonic() + self._batch_window_s
                while len(batch) < self._batch_size:
                    if not self._pending:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or self._closed:
                            break
                        self._cond.wait(remaining)
                        continue
                    candidate = self._pending[0]
                    if (batch_bytes + len(candidate.payload)
                            > self._max_batch_bytes):
                        break
                    self._pending.popleft()
                    batch.append(candidate)
                    batch_bytes += len(candidate.payload)
            self._commit_batch(batch)

    def sync(self) -> None:
        """Flush the file to stable storage (appends already do this)."""
        if self._closed:
            return
        with self._io_lock:
            if self._fsync:
                os.fdatasync(self._fd)

    def close(self) -> None:
        if self._closed:
            return
        with self._cond:
            self._closed = True
            self._cond.notify_all()
        self._writer.join(timeout=30.0)
        if self._writer.is_alive():
            raise AuditLogError("committer did not stop within 30 seconds")
        try:
            if self._fsync and self._fd is not None:
                os.fdatasync(self._fd)
        finally:
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None
            self._lock.release()

    def __enter__(self) -> "AuditLog":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def verify(self, *, include_recovery: bool = True) -> VerificationReport:
        """Re-read and fully verify every frame currently on disk.

        This always checks the entire file (all checksum, hash-chain, and
        sequence invariants), rather than sampling the tail.  By default the
        report also preserves the tail-repair evidence from startup.
        """
        data = self._read_all_bytes()
        report, _, _ = self._scan_bytes(data, collect=False)
        if (include_recovery and self._report.tail_repaired
                and report.tail_bytes == 0 and not report.corrupt):
            report.tail_bytes = self._report.tail_bytes
            report.tail_repaired = True
            report.tail_backup = self._report.tail_backup
        return report

    def integrity_report(self) -> VerificationReport:
        return self.verify()

    def recovery_report(self) -> VerificationReport:
        """The scan performed while opening the log (before later appends)."""
        return self._report

    @classmethod
    def verify_path(cls, path: str | os.PathLike[str]) -> VerificationReport:
        """Read-only full verification without taking the writer lock."""
        probe = cls.__new__(cls)
        probe.path = Path(path)
        try:
            with open(probe.path, "rb") as handle:
                data = handle.read()
        except FileNotFoundError:
            data = b""
        report, _, _ = probe._scan_bytes(data, collect=False)
        return report

    def records(self, *, strict: bool = True) -> list[AuditRecord]:
        """Return validated records in durable file/sequence order."""
        report, records, _ = self._scan_bytes(
            self._read_all_bytes(), collect=True)
        if strict and (report.corrupt or report.tail_bytes):
            raise IntegrityError(report)
        return records

    def read_all(self, *, strict: bool = True) -> list[AuditRecord]:
        return self.records(strict=strict)

    def __iter__(self):
        return iter(self.records())

    def __len__(self) -> int:
        return self.verify().valid_records

    @property
    def last_seq(self) -> int:
        return self._last_seq

    @property
    def last_digest(self) -> bytes:
        return self._last_digest

    @property
    def committed(self) -> int:
        return self._committed

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass
