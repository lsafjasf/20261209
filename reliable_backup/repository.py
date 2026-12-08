"""Atomic backup repository and verified point-in-time restore."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .errors import (
    BackupError,
    ContentMismatchError,
    InvalidManifestError,
    MissingContent,
    MissingContentError,
    NoBackupError,
    RecoveryTimeoutError,
    SpaceBudgetError,
    SourceChangedError,
)
from .manifest import FORMAT, SUFFIX, ManifestHeader, ManifestReader, ManifestWriter
from .model import BackupInfo, GcReport, RestoreReport, VerifyReport
from .source import SourceItem, SourceSnapshot, make_snapshot
from .timeutil import now_ns, to_time_ns

_HEX256 = re.compile(r"^[0-9a-f]{64}$")
_ID = re.compile(r"^[0-9A-Za-z_.-]+$")
_MANIFEST_NAME = re.compile(r"^(?P<ns>\d{20})-(?P<id>[0-9A-Za-z_.-]+)\.rbmanifest$")


@dataclass
class _MissingAccumulator:
    reasons: dict[str, str]
    sizes: dict[str, int]
    paths: dict[str, set[str]]

    def __init__(self) -> None:
        self.reasons = {}
        self.sizes = {}
        self.paths = {}

    def add(self, sha: str, size: int, path: str, reason: str) -> None:
        self.reasons.setdefault(sha, reason)
        self.sizes.setdefault(sha, size)
        self.paths.setdefault(sha, set()).add(path)

    def items(self) -> list[MissingContent]:
        return [
            MissingContent(
                chunk_sha256=sha,
                expected_size=self.sizes[sha],
                paths=tuple(sorted(self.paths[sha])),
                reason=self.reasons[sha],
            )
            for sha in sorted(self.reasons)
        ]


class BackupRepository:
    """Content-addressed chunks plus atomically published snapshot manifests."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        chunk_size: int = 64 * 1024,
        memory_budget_bytes: int = 8 * 1024 * 1024,
        space_budget_bytes: int | None = None,
        restore_space_budget_bytes: int | None = None,
        restore_timeout_seconds: float = 30 * 60,
        fsync: bool = True,
        stale_temp_seconds: float = 24 * 60 * 60,
    ):
        self.root = Path(root).resolve()
        self.chunk_size = int(chunk_size)
        self.memory_budget_bytes = int(memory_budget_bytes)
        self.space_budget_bytes = (
            None if space_budget_bytes is None else int(space_budget_bytes)
        )
        self.restore_space_budget_bytes = (
            None
            if restore_space_budget_bytes is None
            else int(restore_space_budget_bytes)
        )
        self.restore_timeout_seconds = float(restore_timeout_seconds)
        self.fsync = bool(fsync)
        self.stale_temp_seconds = float(stale_temp_seconds)
        if self.chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        if self.memory_budget_bytes < 16384:
            raise ValueError("memory_budget_bytes must be at least 16384")
        if self.space_budget_bytes is not None and self.space_budget_bytes < 1:
            raise ValueError("space_budget_bytes must be positive")
        if (
            self.restore_space_budget_bytes is not None
            and self.restore_space_budget_bytes < 1
        ):
            raise ValueError("restore_space_budget_bytes must be positive")
        if self.restore_timeout_seconds <= 0:
            raise ValueError("restore_timeout_seconds must be positive")

        self._chunk_size = max(
            1, min(self.chunk_size, self.memory_budget_bytes // 4)
        )
        self._copy_buffer = max(
            1, min(self.chunk_size, self.memory_budget_bytes // 8)
        )
        self._max_line_bytes = max(
            4096, min(self.memory_budget_bytes // 4, 1024 * 1024)
        )
        self._peak_buffer_bytes = (
            self._chunk_size + self._copy_buffer + self._max_line_bytes
        )

        self._chunks = self.root / "chunks"
        self._manifests = self.root / "manifests"
        self._catalog = self.root / "catalog.log"
        for directory in (self.root, self._chunks, self._manifests):
            directory.mkdir(parents=True, exist_ok=True)
        if not self._catalog.exists():
            self._catalog.touch()

    # ---------------- low-level durability / accounting ----------------

    def _fsync_dir(self, directory: Path) -> None:
        if not self.fsync:
            return
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        fd = os.open(directory, flags)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def disk_usage(self) -> int:
        total = 0
        for current, _dirs, files in os.walk(self.root):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(current, name))
                except OSError:
                    pass
        return total

    def _reserve_space(self, additional: int) -> None:
        if self.space_budget_bytes is None:
            return
        used = self.disk_usage()
        if used + additional > self.space_budget_bytes:
            raise SpaceBudgetError(
                f"repository space budget exceeded: used={used}, "
                f"additional={additional}, budget={self.space_budget_bytes}"
            )

    def _manifest_size_estimate(self, items: list[SourceItem]) -> int:
        path_bytes = sum(
            len(item.path.encode("utf-8")) + 160 for item in items
        )
        chunk_count = sum(
            (item.size + self._chunk_size - 1) // self._chunk_size
            for item in items
            if item.kind == "file"
        )
        estimate = 4096 + path_bytes + chunk_count * 96
        return int(estimate * 1.15)

    def _append_catalog(self, record: dict) -> None:
        line = (
            json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
        fd = os.open(self._catalog, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            offset = 0
            while offset < len(line):
                written = os.write(fd, line[offset:])
                if written <= 0:
                    raise OSError("catalog append made no progress")
                offset += written
            if self.fsync:
                os.fsync(fd)
        finally:
            os.close(fd)

    def _catalog_state(self) -> tuple[dict[str, dict], set[str]]:
        commits: dict[str, dict] = {}
        forgotten: set[str] = set()
        if not self._catalog.exists():
            return commits, forgotten
        with open(self._catalog, "rb") as handle:
            index = 0
            for line in handle:
                index += 1
                if not line.endswith(b"\n"):
                    break  # interrupted append; it was never acknowledged
                try:
                    record = json.loads(line)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise InvalidManifestError(
                        f"catalog record {index} is corrupt: {exc}"
                    ) from exc
                if not isinstance(record, dict):
                    raise InvalidManifestError(f"catalog record {index} is invalid")
                op = record.get("op")
                backup_id = record.get("id")
                if not isinstance(backup_id, str):
                    raise InvalidManifestError(f"catalog record {index} has no id")
                if op == "commit":
                    commits[backup_id] = record
                    forgotten.discard(backup_id)
                elif op == "forget":
                    forgotten.add(backup_id)
                    commits.pop(backup_id, None)
                else:
                    raise InvalidManifestError(
                        f"catalog record {index} has unknown op {op!r}"
                    )
        return commits, forgotten

    def _catalog_manifest_path(
        self, backup_id: str, record: dict
    ) -> Path | None:
        manifest_name = record.get("manifest")
        if not isinstance(manifest_name, str):
            return None
        match = _MANIFEST_NAME.fullmatch(manifest_name)
        if match is None or match.group("id") != backup_id:
            raise InvalidManifestError(
                f"catalog commit for {backup_id!r} has an invalid manifest name"
            )
        candidate = self._manifests / manifest_name
        return candidate if candidate.exists() else None

    def _manifest_path(self, backup_id: str, snapshot_time_ns: int) -> Path:
        return self._manifests / f"{snapshot_time_ns:020d}-{backup_id}{SUFFIX}"

    @staticmethod
    def _safe_id(backup_id: str) -> str:
        if not backup_id or not _ID.fullmatch(backup_id):
            raise ValueError(
                "backup_id must contain only letters, digits, '_', '.', or '-'"
            )
        return backup_id

    @staticmethod
    def _file_sha256(path: Path, buffer_size: int = 64 * 1024) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            while True:
                block = handle.read(buffer_size)
                if not block:
                    break
                digest.update(block)
        return digest.hexdigest()

    # ---------------- backup path ----------------

    def backup(
        self,
        source,
        *,
        snapshot_time=None,
        backup_id: str | None = None,
        fault_injector: Callable[[str, int], None] | None = None,
    ) -> BackupInfo:
        """Capture one immutable, self-consistent snapshot.

        The manifest is published by ``os.replace`` only after every chunk,
        file hash, and source-stability check has succeeded.  An interruption
        before that boundary leaves only unreferenced temporary/chunk files;
        it can never be selected by point-in-time restore.
        """
        snapshot = make_snapshot(source)
        snapshot_ns = to_time_ns(snapshot_time, default_now=True)
        if snapshot_ns is None:
            raise TypeError("snapshot_time could not be normalized")
        created_ns = now_ns()
        if backup_id is None:
            backup_id = uuid.uuid4().hex
        backup_id = self._safe_id(backup_id)
        try:
            self._path_for_backup(backup_id)
        except NoBackupError:
            pass
        else:
            raise BackupError(f"backup id is already in use: {backup_id}")
        manifest_path = self._manifest_path(backup_id, snapshot_ns)
        if manifest_path.exists():
            raise BackupError(f"backup already exists: {backup_id}")
        manifest_tmp = manifest_path.with_name(
            f".{manifest_path.name}.tmp-{uuid.uuid4().hex}"
        )

        items = snapshot.items
        file_count = sum(item.kind == "file" for item in items)
        header = {
            "t": "h",
            "format": FORMAT,
            "backup_id": backup_id,
            "snapshot_time_ns": snapshot_ns,
            "created_at_ns": created_ns,
            "source_kind": snapshot.kind,
            "entry_count": len(items),
            "file_count": file_count,
            "total_bytes": snapshot.total_bytes,
            "chunk_size": self._chunk_size,
        }
        manifest_reserve = self._manifest_size_estimate(items)
        if (
            self.space_budget_bytes is not None
            and self.disk_usage() + manifest_reserve > self.space_budget_bytes
        ):
            raise SpaceBudgetError(
                f"backup manifest reserve exceeds repository budget: "
                f"budget={self.space_budget_bytes}"
            )
        writer = ManifestWriter(manifest_tmp, header, fsync=self.fsync)
        stage_counts: dict[str, int] = {}
        committed = False
        verified_chunks: set[str] = set()

        def fault(stage: str) -> None:
            ordinal = stage_counts.get(stage, 0)
            stage_counts[stage] = ordinal + 1
            if fault_injector is not None:
                fault_injector(stage, ordinal)

        def space_guard(additional: int) -> None:
            if self.space_budget_bytes is None:
                return
            used = self.disk_usage()
            remaining_manifest = max(
                0, manifest_reserve - writer.bytes_written
            )
            if used + additional + remaining_manifest > self.space_budget_bytes:
                raise SpaceBudgetError(
                    f"repository space budget exceeded: used={used}, "
                    f"additional={additional}, "
                    f"manifest reserve={remaining_manifest}, "
                    f"budget={self.space_budget_bytes}"
                )

        try:
            space_guard(0)
            for item in items:
                if item.kind == "dir":
                    writer.add_dir(item.path, item.mode, item.mtime_ns)
                    fault("manifest-dir")
                    continue
                self._backup_file(
                    snapshot,
                    item,
                    writer,
                    verified_chunks,
                    fault,
                    space_guard,
                )

            snapshot.check_stable()
            body_sha256 = writer.finish()
            fault("manifest-finish")
            self._reserve_space(0)
            os.replace(manifest_tmp, manifest_path)
            self._fsync_dir(self._manifests)
            committed = True

            self._append_catalog(
                {
                    "op": "commit",
                    "id": backup_id,
                    "snapshot_time_ns": snapshot_ns,
                    "created_at_ns": created_ns,
                    "manifest": manifest_path.name,
                    "body_sha256": body_sha256,
                }
            )
            fault("catalog")
            fault("commit")
            return BackupInfo(
                backup_id=backup_id,
                snapshot_time_ns=snapshot_ns,
                created_at_ns=created_ns,
                source_kind=snapshot.kind,
                entry_count=len(items),
                file_count=file_count,
                total_bytes=snapshot.total_bytes,
                manifest_sha256=body_sha256,
            )
        except BaseException:
            if not committed:
                writer.abort()
                try:
                    manifest_tmp.unlink()
                except FileNotFoundError:
                    pass
            raise

    def _backup_file(
        self,
        snapshot: SourceSnapshot,
        item: SourceItem,
        writer: ManifestWriter,
        verified_chunks: set[str],
        fault: Callable[[str], None],
        space_guard: Callable[[int], None],
    ) -> None:
        writer.begin_file(item.path, item.size, item.mode, item.mtime_ns)
        digest = hashlib.sha256()
        remaining = item.size
        reader = snapshot.open_file(item.path)
        try:
            while remaining:
                data = reader.read(min(self._chunk_size, remaining))
                if not data:
                    raise SourceChangedError(
                        f"source file became shorter while reading: {item.path}"
                    )
                if len(data) > remaining:
                    raise SourceChangedError(
                        f"source file grew while reading: {item.path}"
                    )
                digest.update(data)
                chunk_sha = hashlib.sha256(data).hexdigest()
                self._store_chunk_bytes(
                    chunk_sha,
                    data,
                    verified_chunks,
                    fault,
                    space_guard,
                )
                writer.add_chunk(chunk_sha, len(data))
                fault("manifest-chunk")
                remaining -= len(data)
            extra = reader.read(1)
            if extra:
                raise SourceChangedError(
                    f"source file grew while reading: {item.path}"
                )
        finally:
            reader.close()
        writer.end_file(digest.hexdigest())
        fault("manifest-file")

    def _store_chunk_bytes(
        self,
        sha256: str,
        data: bytes,
        verified_chunks: set[str],
        fault: Callable[[str], None],
        space_guard: Callable[[int], None],
    ) -> None:
        target = self._chunks / sha256
        if sha256 in verified_chunks and target.exists():
            fault("chunk")
            return
        if target.exists() and target.stat().st_size == len(data):
            if self._file_sha256(target, self._copy_buffer) == sha256:
                verified_chunks.add(sha256)
                fault("chunk")
                return
        space_guard(len(data))
        temp = self._chunks / f".tmp-{uuid.uuid4().hex}"
        try:
            with open(temp, "xb") as handle:
                handle.write(data)
                handle.flush()
                if self.fsync:
                    os.fsync(handle.fileno())
            fault("chunk-temp")
            os.replace(temp, target)
            self._fsync_dir(self._chunks)
        finally:
            try:
                temp.unlink()
            except FileNotFoundError:
                pass
        verified_chunks.add(sha256)
        fault("chunk")

    # ---------------- manifest discovery / validation ----------------

    @staticmethod
    def _safe_relpath(value, what: str = "path") -> str:
        if not isinstance(value, str) or not value:
            raise InvalidManifestError(f"manifest {what} is empty or not a string")
        if value.startswith("/") or "\\" in value or "\x00" in value:
            raise InvalidManifestError(f"manifest {what} is not portable: {value!r}")
        if any(part in ("", ".", "..") for part in value.split("/")):
            raise InvalidManifestError(f"manifest {what} has an unsafe segment: {value!r}")
        return value

    def _manifest_files(self) -> dict[str, tuple[int, Path]]:
        found: dict[str, tuple[int, Path]] = {}
        for path in self._manifests.iterdir():
            if not path.is_file() or not path.name.endswith(SUFFIX):
                continue
            match = _MANIFEST_NAME.fullmatch(path.name)
            if match is None:
                raise InvalidManifestError(f"invalid committed manifest name: {path.name}")
            backup_id = match.group("id")
            if backup_id in found:
                raise InvalidManifestError(f"duplicate manifest for backup {backup_id}")
            found[backup_id] = (int(match.group("ns")), path)
        return found

    def _timeline(self) -> list[tuple[int, str, Path | None]]:
        commits, forgotten = self._catalog_state()
        files = self._manifest_files()
        timeline: list[tuple[int, str, Path | None]] = []
        seen: set[str] = set()
        for backup_id, record in commits.items():
            snapshot_ns = record.get("snapshot_time_ns")
            if isinstance(snapshot_ns, bool) or not isinstance(snapshot_ns, int):
                raise InvalidManifestError(
                    f"catalog commit {backup_id!r} has no snapshot time"
                )
            path = self._catalog_manifest_path(backup_id, record)
            if path is None and backup_id in files:
                path = files[backup_id][1]
            timeline.append((snapshot_ns, backup_id, path))
            seen.add(backup_id)
        for backup_id, (snapshot_ns, path) in files.items():
            if backup_id not in seen and backup_id not in forgotten:
                timeline.append((snapshot_ns, backup_id, path))
        timeline.sort(key=lambda item: (item[0], item[1]), reverse=True)
        return timeline

    def _path_for_backup(self, backup_id: str) -> Path:
        commits, _forgotten = self._catalog_state()
        record = commits.get(backup_id)
        if record is not None:
            path = self._catalog_manifest_path(backup_id, record)
            if path is not None:
                return path
        files = self._manifest_files()
        if backup_id in files:
            return files[backup_id][1]
        if record is not None:
            raise InvalidManifestError(
                f"catalog references a missing committed manifest for {backup_id!r}"
            )
        raise NoBackupError(f"unknown backup: {backup_id!r}")

    def _header(self, path: Path) -> ManifestHeader:
        try:
            with ManifestReader(path, max_line_bytes=self._max_line_bytes) as reader:
                header = reader.header
        except OSError as exc:
            raise InvalidManifestError(f"cannot read manifest {path}: {exc}") from exc
        match = _MANIFEST_NAME.fullmatch(path.name)
        if match is None:
            raise InvalidManifestError(f"invalid manifest name: {path.name}")
        if header.backup_id != match.group("id"):
            raise InvalidManifestError(f"manifest id does not match filename: {path.name}")
        if header.snapshot_time_ns != int(match.group("ns")):
            raise InvalidManifestError(
                f"manifest snapshot time does not match filename: {path.name}"
            )
        if header.entry_count < 0 or header.file_count < 0 or header.total_bytes < 0:
            raise InvalidManifestError(f"negative counters in manifest: {path.name}")
        return header

    @dataclass(frozen=True)
    class _ScanResult:
        header: ManifestHeader
        body_sha256: str
        files: int
        dirs: int
        chunks: int
        bytes_checked: int

    def _verify_chunk(
        self,
        sha256: str,
        expected_size: int,
        cache: dict[str, str | None],
    ) -> str | None:
        if sha256 in cache:
            return cache[sha256]
        path = self._chunks / sha256
        try:
            stat_result = path.stat()
        except FileNotFoundError:
            cache[sha256] = "missing"
            return "missing"
        except OSError:
            cache[sha256] = "unreadable"
            return "unreadable"
        if not path.is_file() or stat_result.st_size != expected_size:
            cache[sha256] = "corrupt"
            return "corrupt"
        try:
            actual = self._file_sha256(path, self._copy_buffer)
        except OSError:
            cache[sha256] = "unreadable"
            return "unreadable"
        reason = None if actual == sha256 else "corrupt"
        cache[sha256] = reason
        return reason

    def _scan_manifest(
        self,
        path: Path,
        *,
        verify_content: bool,
        deadline: float | None = None,
        missing: _MissingAccumulator | None = None,
        chunk_cache: dict[str, str | None] | None = None,
        chunk_sink: set[str] | None = None,
    ) -> "BackupRepository._ScanResult":
        if missing is None:
            missing = _MissingAccumulator()
        if chunk_cache is None:
            chunk_cache = {}
        try:
            reader = ManifestReader(path, max_line_bytes=self._max_line_bytes)
        except OSError as exc:
            raise InvalidManifestError(f"cannot read manifest {path}: {exc}") from exc
        self._header(path)
        entry_count = 0
        file_count = 0
        dir_count = 0
        chunk_count = 0
        byte_count = 0
        current: dict | None = None
        try:
            for value in reader.entries():
                self._check_deadline(deadline)
                kind = value.get("t")
                if kind == "d":
                    if current is not None:
                        raise InvalidManifestError("directory entry inside a file")
                    self._safe_relpath(value.get("path"))
                    entry_count += 1
                    dir_count += 1
                elif kind == "f":
                    if current is not None:
                        raise InvalidManifestError("nested file entry")
                    logical = self._safe_relpath(value.get("path"))
                    size = self._manifest_int(value.get("size"), "size")
                    if size < 0:
                        raise InvalidManifestError("negative file size")
                    current = {
                        "path": logical,
                        "size": size,
                        "chunk_bytes": 0,
                    }
                    entry_count += 1
                    file_count += 1
                    byte_count += size
                elif kind == "c":
                    if current is None:
                        raise InvalidManifestError("chunk outside a file entry")
                    sha = value.get("sha256")
                    if not isinstance(sha, str) or not _HEX256.fullmatch(sha):
                        raise InvalidManifestError("invalid chunk sha256")
                    size = self._manifest_int(value.get("size"), "size")
                    if size <= 0:
                        raise InvalidManifestError("chunk size must be positive")
                    current["chunk_bytes"] += size
                    chunk_count += 1
                    if chunk_sink is not None:
                        chunk_sink.add(sha)
                    if current["chunk_bytes"] > current["size"]:
                        raise InvalidManifestError("file chunks exceed declared size")
                    if verify_content:
                        reason = self._verify_chunk(sha, size, chunk_cache)
                        if reason is not None:
                            missing.add(sha, size, current["path"], reason)
                elif kind == "e":
                    if current is None:
                        raise InvalidManifestError("file trailer without file header")
                    sha = value.get("sha256")
                    if not isinstance(sha, str) or not _HEX256.fullmatch(sha):
                        raise InvalidManifestError("invalid file sha256")
                    if current["chunk_bytes"] != current["size"]:
                        raise InvalidManifestError("file chunk sizes do not match file size")
                    current = None
                else:
                    raise InvalidManifestError(f"unknown manifest entry type: {kind!r}")
            if current is not None:
                raise InvalidManifestError("manifest ended inside a file entry")
            if reader.body_sha256 is None:
                raise InvalidManifestError("manifest checksum was not validated")
        finally:
            reader.close()
        header = reader.header
        if entry_count != header.entry_count:
            raise InvalidManifestError("manifest entry count mismatch")
        if file_count != header.file_count:
            raise InvalidManifestError("manifest file count mismatch")
        if byte_count != header.total_bytes:
            raise InvalidManifestError("manifest byte count mismatch")
        return self._ScanResult(
            header=header,
            body_sha256=reader.body_sha256,
            files=file_count,
            dirs=dir_count,
            chunks=chunk_count,
            bytes_checked=byte_count,
        )

    @staticmethod
    def _manifest_int(value, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise InvalidManifestError(f"manifest field {field!r} is not an integer")
        return value

    def _check_deadline(self, deadline: float | None) -> None:
        if deadline is not None and time.monotonic() > deadline:
            raise RecoveryTimeoutError(
                f"recovery exceeded its deadline of "
                f"{self.restore_timeout_seconds:g} seconds"
            )

    # ---------------- public inspection API ----------------

    @staticmethod
    def _info_from(
        path: Path, header: ManifestHeader, body_sha256: str
    ) -> BackupInfo:
        return BackupInfo(
            backup_id=header.backup_id,
            snapshot_time_ns=header.snapshot_time_ns,
            created_at_ns=header.created_at_ns,
            source_kind=header.source_kind,
            entry_count=header.entry_count,
            file_count=header.file_count,
            total_bytes=header.total_bytes,
            manifest_sha256=body_sha256,
        )

    def info(self, backup_id: str) -> BackupInfo:
        path = self._path_for_backup(backup_id)
        scan = self._scan_manifest(path, verify_content=False)
        return self._info_from(path, scan.header, scan.body_sha256)

    def list_backups(self) -> list[BackupInfo]:
        infos: list[BackupInfo] = []
        for _snapshot_ns, backup_id, path in self._timeline():
            if path is None:
                raise InvalidManifestError(
                    f"committed manifest is missing for backup {backup_id!r}"
                )
            scan = self._scan_manifest(path, verify_content=False)
            infos.append(self._info_from(path, scan.header, scan.body_sha256))
        infos.sort(key=lambda info: (info.snapshot_time_ns, info.backup_id))
        return infos

    def select_backup(self, target_time=None) -> BackupInfo:
        """Return the newest committed snapshot at or before ``target_time``."""
        target_ns = to_time_ns(target_time)
        for snapshot_ns, backup_id, path in self._timeline():
            if target_ns is not None and snapshot_ns > target_ns:
                continue
            if path is None:
                raise InvalidManifestError(
                    f"catalog references a missing committed manifest for "
                    f"backup {backup_id!r}"
                )
            scan = self._scan_manifest(path, verify_content=False)
            return self._info_from(path, scan.header, scan.body_sha256)
        if target_ns is None:
            raise NoBackupError("no committed backups exist")
        raise NoBackupError(f"no backup exists at or before {target_ns} ns")

    def verify_backup(self, backup_id: str) -> VerifyReport:
        """Check every chunk referenced by a committed backup.

        The scan does not stop at the first failure.  ``report.missing``
        contains all distinct unavailable chunks and every affected path.
        """
        started = time.monotonic()
        deadline = started + self.restore_timeout_seconds
        path = self._path_for_backup(backup_id)
        missing = _MissingAccumulator()
        cache: dict[str, str | None] = {}
        scan = self._scan_manifest(
            path,
            verify_content=True,
            deadline=deadline,
            missing=missing,
            chunk_cache=cache,
        )
        return VerifyReport(
            backup_id=backup_id,
            snapshot_time_ns=scan.header.snapshot_time_ns,
            files_checked=scan.files,
            chunks_checked=scan.chunks,
            bytes_checked=scan.bytes_checked,
            missing=tuple(missing.items()),
            elapsed_seconds=time.monotonic() - started,
        )

    # ---------------- restore path ----------------

    def restore(
        self,
        target_time=None,
        destination: str | os.PathLike[str] | None = None,
        *,
        backup_id: str | None = None,
    ) -> RestoreReport:
        """Restore one exact snapshot into ``destination``.

        Missing content is fully collected and reported *before* the staging
        tree is created.  The destination is replaced only after every file
        has been rebuilt and its SHA-256 checked against the manifest.
        """
        if destination is None:
            raise TypeError("destination is required")
        started = time.monotonic()
        deadline = started + self.restore_timeout_seconds
        target_ns = to_time_ns(target_time)

        if backup_id is None:
            selected = self.select_backup(target_ns)
            path = self._path_for_backup(selected.backup_id)
        else:
            path = self._path_for_backup(backup_id)
            selected = self.info(backup_id)
            if target_ns is not None and selected.snapshot_time_ns > target_ns:
                raise NoBackupError(
                    f"backup {backup_id!r} is newer than the requested target"
                )

        missing = _MissingAccumulator()
        cache: dict[str, str | None] = {}
        scan = self._scan_manifest(
            path,
            verify_content=True,
            deadline=deadline,
            missing=missing,
            chunk_cache=cache,
        )
        missing_items = missing.items()
        if missing_items:
            raise MissingContentError(selected.backup_id, missing_items)

        dest = Path(destination).resolve()
        if dest == self.root or self.root in dest.parents:
            raise BackupError("restore destination must be outside the repository")
        parent = dest.parent
        parent.mkdir(parents=True, exist_ok=True)
        self._recover_destination(dest)
        if dest.exists() and not dest.is_dir():
            raise BackupError(f"restore destination is not a directory: {dest}")
        self._check_restore_space(parent, scan.header.total_bytes)

        staging = parent / f".{dest.name}.restore-{uuid.uuid4().hex}"
        staging.mkdir(parents=False, exist_ok=False)
        old_path: Path | None = None
        try:
            try:
                files, dirs = self._copy_manifest_to(
                    path, staging, deadline, selected.backup_id
                )
            except MissingContentError as exc:
                # Content changed between the preflight scan and the copy.
                # Re-scan everything so the replacement report remains
                # lossless rather than mentioning only the first racing block.
                late_missing = _MissingAccumulator()
                self._scan_manifest(
                    path,
                    verify_content=True,
                    deadline=deadline,
                    missing=late_missing,
                )
                items = late_missing.items()
                if not items:
                    raise
                raise MissingContentError(selected.backup_id, items) from exc
            self._check_deadline(deadline)
            if dest.exists():
                old_path = parent / f".{dest.name}.old-{uuid.uuid4().hex}"
                os.replace(dest, old_path)
            try:
                os.replace(staging, dest)
            except BaseException:
                if old_path is not None and old_path.exists() and not dest.exists():
                    os.replace(old_path, dest)
                raise
            self._fsync_dir(parent)
            if old_path is not None:
                self._remove_path(old_path)
            staging = None  # type: ignore[assignment]
        finally:
            if staging is not None and staging.exists():
                self._remove_path(staging)

        elapsed = time.monotonic() - started
        return RestoreReport(
            backup_id=selected.backup_id,
            snapshot_time_ns=selected.snapshot_time_ns,
            target_time_ns=target_ns,
            destination=str(dest),
            files_restored=files,
            directories_restored=dirs,
            bytes_restored=scan.bytes_checked,
            elapsed_seconds=elapsed,
            diff=0,
            missing_reported=0,
            peak_buffer_bytes=self._peak_buffer_bytes,
            staging_bytes=scan.header.total_bytes,
            atomic_swap=True,
        )

    def _recover_destination(self, dest: Path) -> None:
        """Roll back or clean swap artifacts left by an interrupted restore."""
        parent = dest.parent
        restore_prefix = f".{dest.name}.restore-"
        old_prefix = f".{dest.name}.old-"
        stages = [
            path for path in parent.iterdir()
            if path.is_dir() and path.name.startswith(restore_prefix)
        ]
        olds = [
            path for path in parent.iterdir()
            if path.is_dir() and path.name.startswith(old_prefix)
        ]
        if not dest.exists() and olds:
            winner = max(olds, key=lambda path: path.stat().st_mtime_ns)
            os.replace(winner, dest)
            olds.remove(winner)
        for path in stages + olds:
            self._remove_path(path)

    def _check_restore_space(self, parent: Path, required_bytes: int) -> None:
        budget = self.restore_space_budget_bytes
        if budget is not None and required_bytes > budget:
            raise SpaceBudgetError(
                f"restore needs {required_bytes} bytes of staging space, "
                f"budget is {budget}"
            )
        try:
            free = shutil.disk_usage(parent).free
        except OSError as exc:
            raise SpaceBudgetError(f"cannot determine free space for {parent}: {exc}")
        reserve = min(1024 * 1024, max(4096, required_bytes // 100))
        if free < required_bytes + reserve:
            raise SpaceBudgetError(
                f"restore needs {required_bytes} bytes plus reserve, "
                f"only {free} bytes are free"
            )

    def _copy_manifest_to(
        self,
        manifest_path: Path,
        staging: Path,
        deadline: float,
        backup_id: str,
    ) -> tuple[int, int]:
        reader = ManifestReader(manifest_path, max_line_bytes=self._max_line_bytes)
        files = 0
        dirs = 0
        current: dict | None = None
        pending_dir_times: list[tuple[Path, int | None, int | None]] = []

        def ensure_parent(path: str) -> Path:
            target = staging / path
            target.parent.mkdir(parents=True, exist_ok=True)
            return target

        try:
            for value in reader.entries():
                self._check_deadline(deadline)
                kind = value.get("t")
                if kind == "d":
                    if current is not None:
                        raise InvalidManifestError("directory inside file entry")
                    logical = self._safe_relpath(value.get("path"))
                    target = staging / logical
                    target.mkdir(parents=True, exist_ok=True)
                    pending_dir_times.append(
                        (target, value.get("mode"), value.get("mtime_ns"))
                    )
                    dirs += 1
                elif kind == "f":
                    if current is not None:
                        raise InvalidManifestError("nested file entry")
                    logical = self._safe_relpath(value.get("path"))
                    size = self._manifest_int(value.get("size"), "size")
                    target = ensure_parent(logical)
                    handle = open(target, "xb")
                    current = {
                        "path": logical,
                        "size": size,
                        "written": 0,
                        "sha": hashlib.sha256(),
                        "handle": handle,
                        "mode": value.get("mode"),
                        "mtime_ns": value.get("mtime_ns"),
                    }
                elif kind == "c":
                    if current is None:
                        raise InvalidManifestError("chunk outside file entry")
                    sha = value.get("sha256")
                    size = self._manifest_int(value.get("size"), "size")
                    if not isinstance(sha, str) or not _HEX256.fullmatch(sha):
                        raise InvalidManifestError("invalid chunk hash during restore")
                    self._copy_chunk(
                        sha,
                        size,
                        current["path"],
                        current["handle"],
                        current["sha"],
                        deadline,
                        backup_id,
                    )
                    current["written"] += size
                    if current["written"] > current["size"]:
                        raise InvalidManifestError("restored file exceeds declared size")
                elif kind == "e":
                    if current is None:
                        raise InvalidManifestError("file trailer without file header")
                    expected = value.get("sha256")
                    if current["written"] != current["size"]:
                        raise InvalidManifestError("restored file size mismatch")
                    actual = current["sha"].hexdigest()
                    if not isinstance(expected, str) or actual != expected:
                        raise ContentMismatchError(
                            f"file hash mismatch while restoring {current['path']!r}"
                        )
                    handle = current["handle"]
                    handle.flush()
                    if self.fsync:
                        os.fsync(handle.fileno())
                    handle.close()
                    target = staging / current["path"]
                    self._set_metadata(
                        target, current["mode"], current["mtime_ns"], is_dir=False
                    )
                    files += 1
                    current = None
                else:
                    raise InvalidManifestError(
                        f"unknown manifest entry during restore: {kind!r}"
                    )
            if current is not None:
                raise InvalidManifestError("manifest ended inside a file entry")
        finally:
            if current is not None:
                current["handle"].close()
            reader.close()
        for target, mode, mtime_ns in reversed(pending_dir_times):
            self._set_metadata(target, mode, mtime_ns, is_dir=True)
        return files, dirs

    def _copy_chunk(
        self,
        sha: str,
        expected_size: int,
        logical_path: str,
        handle,
        file_hash,
        deadline: float,
        backup_id: str,
    ) -> None:
        chunk_path = self._chunks / sha
        try:
            stat_result = chunk_path.stat()
        except OSError:
            raise MissingContentError(
                backup_id,
                [
                    MissingContent(
                        chunk_sha256=sha,
                        expected_size=expected_size,
                        paths=(logical_path,),
                        reason="missing",
                    )
                ],
            )
        if stat_result.st_size != expected_size:
            raise MissingContentError(
                backup_id,
                [
                    MissingContent(
                        chunk_sha256=sha,
                        expected_size=expected_size,
                        paths=(logical_path,),
                        reason="corrupt",
                    )
                ],
            )
        chunk_hash = hashlib.sha256()
        remaining = expected_size
        try:
            source = open(chunk_path, "rb")
        except OSError:
            raise MissingContentError(
                backup_id,
                [
                    MissingContent(
                        chunk_sha256=sha,
                        expected_size=expected_size,
                        paths=(logical_path,),
                        reason="unreadable",
                    )
                ],
            )
        try:
            while remaining:
                self._check_deadline(deadline)
                block = source.read(min(self._copy_buffer, remaining))
                if not block:
                    raise ContentMismatchError(
                        f"chunk {sha[:12]} was truncated during restore"
                    )
                chunk_hash.update(block)
                file_hash.update(block)
                handle.write(block)
                remaining -= len(block)
            if source.read(1):
                raise ContentMismatchError(
                    f"chunk {sha[:12]} grew during restore"
                )
        finally:
            source.close()
        if chunk_hash.hexdigest() != sha:
            raise ContentMismatchError(
                f"chunk {sha[:12]} changed content during restore"
            )

    @staticmethod
    def _set_metadata(
        target: Path, mode, mtime_ns, *, is_dir: bool
    ) -> None:
        if isinstance(mode, int) and not isinstance(mode, bool):
            try:
                os.chmod(target, mode)
            except OSError:
                pass
        if isinstance(mtime_ns, int) and not isinstance(mtime_ns, bool):
            try:
                os.utime(target, ns=(mtime_ns, mtime_ns), follow_symlinks=False)
            except OSError:
                pass

    @staticmethod
    def _remove_path(path: Path) -> None:
        try:
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink()
        except FileNotFoundError:
            pass

    # ---------------- retention / space reclamation ----------------

    def forget_backup(self, backup_id: str) -> None:
        """Mark a snapshot as intentionally deleted before calling ``gc``."""
        _commits, forgotten = self._catalog_state()
        if backup_id in forgotten:
            return
        path = self._path_for_backup(backup_id)
        self._append_catalog({"op": "forget", "id": backup_id, "manifest": path.name})

    def gc(self, *, dry_run: bool = False, remove_orphans: bool = True) -> GcReport:
        """Delete forgotten manifests and unreferenced chunks.

        All surviving manifests are validated before anything is removed.  A
        catalog entry whose manifest disappeared is reported as a hard error;
        GC never guesses which chunks might have belonged to it.
        """
        commits, forgotten = self._catalog_state()
        files = self._manifest_files()
        for backup_id in commits:
            if backup_id not in files and backup_id not in forgotten:
                raise InvalidManifestError(
                    f"catalog references a missing committed manifest for "
                    f"backup {backup_id!r}"
                )

        referenced: set[str] = set()
        manifests_to_remove: list[Path] = []
        for backup_id, (_snapshot_ns, path) in files.items():
            if backup_id in forgotten:
                manifests_to_remove.append(path)
                continue
            self._scan_manifest(
                path, verify_content=False, chunk_sink=referenced
            )

        temp_files: list[Path] = []
        now = time.time()
        for directory in (self._chunks, self._manifests):
            for path in directory.iterdir():
                if path.name.startswith(".") and path.is_file():
                    try:
                        age = now - path.stat().st_mtime
                    except OSError:
                        age = self.stale_temp_seconds
                    if age >= self.stale_temp_seconds:
                        temp_files.append(path)

        chunk_files: list[Path] = []
        if remove_orphans:
            for path in self._chunks.iterdir():
                if not path.is_file() or path.name.startswith("."):
                    continue
                if path.name not in referenced:
                    chunk_files.append(path)

        def size_of(paths: list[Path]) -> int:
            total = 0
            for path in paths:
                try:
                    total += path.stat().st_size
                except OSError:
                    pass
            return total

        freed = size_of(manifests_to_remove) + size_of(chunk_files) + size_of(temp_files)
        if not dry_run:
            for path in manifests_to_remove + chunk_files + temp_files:
                self._remove_path(path)
            self._fsync_dir(self._manifests)
            self._fsync_dir(self._chunks)
        return GcReport(
            manifests_removed=len(manifests_to_remove),
            chunks_removed=len(chunk_files),
            temp_files_removed=len(temp_files),
            bytes_freed=freed,
        )
