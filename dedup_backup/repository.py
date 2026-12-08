"""Main deduplicated backup repository API."""

from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from .chunking import iter_chunk_plan, sha256_hex
from .errors import BackupNotFoundError, DedupBackupError, IntegrityError
from .locking import ReentrantRepositoryLock
from .manifest import (
    MANIFEST_FORMAT,
    atomic_write_json,
    load_manifest,
    manifest_path,
    new_backup_id,
    validate_backup_id,
)


@dataclass(frozen=True, slots=True)
class BackupResult:
    """Summary returned after a backup is committed."""

    backup_id: str
    file_count: int
    logical_bytes: int
    chunk_references: int
    unique_chunks: int
    new_chunks: int
    reused_chunks: int
    created_at_ns: int

    def as_dict(self) -> dict[str, int | str]:
        return {
            "backup_id": self.backup_id,
            "file_count": self.file_count,
            "logical_bytes": self.logical_bytes,
            "chunk_references": self.chunk_references,
            "unique_chunks": self.unique_chunks,
            "new_chunks": self.new_chunks,
            "reused_chunks": self.reused_chunks,
            "created_at_ns": self.created_at_ns,
        }


@dataclass(frozen=True, slots=True)
class RestoreReport:
    """Outcome of restoring or verifying one backup."""

    backup_id: str
    destination: str | None
    files_restored: int
    bytes_restored: int
    chunks_verified: int
    ok: bool
    errors: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, object]:
        return {
            "backup_id": self.backup_id,
            "destination": self.destination,
            "files_restored": self.files_restored,
            "bytes_restored": self.bytes_restored,
            "chunks_verified": self.chunks_verified,
            "ok": self.ok,
            "errors": list(self.errors),
        }


class DedupBackupRepository:
    """A content-addressed backup store with manifest-based ownership."""

    def __init__(
        self,
        root: str | Path,
        *,
        chunk_min_size: int = 4096,
        chunk_target_size: int = 16384,
        chunk_max_size: int = 65536,
    ) -> None:
        if not (0 < chunk_min_size <= chunk_target_size <= chunk_max_size):
            raise ValueError("invalid chunk size configuration")

        self.root = Path(root)
        self.chunk_min_size = chunk_min_size
        self.chunk_target_size = chunk_target_size
        self.chunk_max_size = chunk_max_size
        self.chunks_dir = self.root / "chunks"
        self.manifests_dir = self.root / "manifests"
        self.trash_dir = self.root / "trash"
        self.temp_dir = self.root / "tmp"
        self.lock_path = self.root / "repo.lock"

        for directory in (
            self.root,
            self.chunks_dir,
            self.manifests_dir,
            self.trash_dir,
            self.temp_dir,
        ):
            directory.mkdir(parents=True, exist_ok=True)

        self._lock = ReentrantRepositoryLock(self.lock_path)

    def close(self) -> None:
        self._lock.close()

    def __enter__(self) -> "DedupBackupRepository":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    # ------------------------------------------------------------- storage

    def chunk_path(self, chunk_id: str) -> Path:
        if len(chunk_id) != 64 or any(c not in "0123456789abcdef" for c in chunk_id):
            raise ValueError("invalid SHA-256 chunk id")
        return self.chunks_dir / chunk_id[:2] / chunk_id[2:]

    def has_chunk(self, chunk_id: str) -> bool:
        return self.chunk_path(chunk_id).is_file()

    def _store_chunk(self, chunk_id: str, data: bytes) -> bool:
        """Store one immutable chunk. Return ``True`` when newly written."""
        path = self.chunk_path(chunk_id)
        if path.is_file() and path.stat().st_size == len(data):
            return False
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.parent / f".{chunk_id}.{os.getpid()}.tmp"
        try:
            with open(temporary, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            try:
                directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                pass
        except BaseException:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
            raise
        return True

    # -------------------------------------------------------------- backups

    def backup_files(
        self,
        files: Mapping[str, bytes] | Iterable[tuple[str, bytes]],
        backup_id: str | None = None,
        *,
        created_at_ns: int | None = None,
        source: str = "mapping",
    ) -> BackupResult:
        if isinstance(files, Mapping):
            items = list(files.items())
        else:
            items = list(files)

        with self._lock:
            backup_id = validate_backup_id(backup_id or new_backup_id())
            manifest_file = manifest_path(self.root, backup_id)
            if manifest_file.exists():
                raise DedupBackupError(f"backup already exists: {backup_id}")

            file_records: list[dict[str, Any]] = []
            unique_chunks: set[str] = set()
            new_chunks = 0
            reused_chunks = 0
            references = 0
            logical_bytes = 0

            for raw_path, content in items:
                relative_path = self._safe_relative_path(raw_path)
                data = bytes(content)
                logical_bytes += len(data)
                chunk_records: list[dict[str, Any]] = []

                for plan in iter_chunk_plan(
                    data,
                    min_size=self.chunk_min_size,
                    target_size=self.chunk_target_size,
                    max_size=self.chunk_max_size,
                ):
                    chunk_data = data[plan.offset : plan.end]
                    written = self._store_chunk(plan.chunk_id, chunk_data)
                    if written:
                        new_chunks += 1
                    else:
                        reused_chunks += 1
                    unique_chunks.add(plan.chunk_id)
                    references += 1
                    chunk_records.append(
                        {
                            "id": plan.chunk_id,
                            "offset": plan.offset,
                            "length": plan.length,
                        }
                    )

                file_records.append(
                    {
                        "path": relative_path,
                        "size": len(data),
                        "sha256": sha256_hex(data),
                        "chunks": chunk_records,
                    }
                )

            created_at = created_at_ns or time.time_ns()
            manifest = {
                "format": MANIFEST_FORMAT,
                "backup_id": backup_id,
                "created_at_ns": created_at,
                "source": source,
                "chunking": {
                    "algorithm": "gear-content-defined-sha256",
                    "min_size": self.chunk_min_size,
                    "target_size": self.chunk_target_size,
                    "max_size": self.chunk_max_size,
                },
                "file_count": len(file_records),
                "total_bytes": logical_bytes,
                "files": file_records,
            }
            atomic_write_json(manifest_file, manifest)
            return BackupResult(
                backup_id=backup_id,
                file_count=len(file_records),
                logical_bytes=logical_bytes,
                chunk_references=references,
                unique_chunks=len(unique_chunks),
                new_chunks=new_chunks,
                reused_chunks=reused_chunks,
                created_at_ns=created_at,
            )

    def backup_directory(
        self, source: str | Path, backup_id: str | None = None
    ) -> BackupResult:
        source_path = Path(source).resolve()
        if not source_path.is_dir():
            raise FileNotFoundError(f"source directory not found: {source}")
        files: dict[str, bytes] = {}
        for path in sorted(source_path.rglob("*")):
            if path.is_file() and not path.is_symlink():
                files[path.relative_to(source_path).as_posix()] = path.read_bytes()
        return self.backup_files(files, backup_id=backup_id, source=str(source_path))

    @staticmethod
    def _safe_relative_path(raw_path: str) -> str:
        if not isinstance(raw_path, str) or not raw_path:
            raise ValueError("backup file path must be a non-empty string")
        normalized = raw_path.replace("\\", "/")
        while normalized.startswith("/"):
            normalized = normalized[1:]
        parts = [part for part in normalized.split("/") if part not in ("", ".")]
        if not parts or any(part == ".." for part in parts):
            raise ValueError(f"unsafe backup file path: {raw_path!r}")
        return "/".join(parts)

    # ------------------------------------------------------------- manifests

    def list_backups(self) -> list[dict[str, Any]]:
        with self._lock:
            manifests = [
                load_manifest(self.root, path.stem)
                for path in sorted(self.manifests_dir.glob("*.json"))
            ]
        manifests.sort(key=lambda item: (item.get("created_at_ns", 0), item["backup_id"]))
        return manifests

    def get_backup(self, backup_id: str) -> dict[str, Any]:
        with self._lock:
            return load_manifest(self.root, backup_id)

    def backup_exists(self, backup_id: str) -> bool:
        return manifest_path(self.root, validate_backup_id(backup_id)).is_file()

    def require_backup(self, backup_id: str) -> dict[str, Any]:
        try:
            return self.get_backup(backup_id)
        except BackupNotFoundError as exc:
            raise BackupNotFoundError(f"backup not found: {backup_id}") from exc

    # --------------------------------------------------------------- delete

    def delete_backup(
        self, backup_id: str, *, retain_manifest: bool = False
    ) -> dict[str, Any]:
        """Remove one backup from the active namespace.

        Chunk files are never deleted here.  Ownership is represented by active
        manifests, so shared chunks remain for every other backup.  Physical
        reclamation happens later in :meth:`reclaim`.
        """
        with self._lock:
            manifest = self.require_backup(backup_id)
            manifest_file = manifest_path(self.root, backup_id)
            if retain_manifest:
                self.trash_dir.mkdir(parents=True, exist_ok=True)
                trashed = self.trash_dir / f"{backup_id}.{time.time_ns()}.json"
                os.replace(manifest_file, trashed)
                try:
                    directory_fd = os.open(self.manifests_dir, os.O_RDONLY | os.O_DIRECTORY)
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
                except OSError:
                    pass
                return {
                    "backup_id": backup_id,
                    "removed_manifest": str(manifest_file),
                    "retained_manifest": str(trashed),
                    "deleted_chunks": 0,
                }

            manifest_file.unlink()
            try:
                directory_fd = os.open(self.manifests_dir, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                pass
            return {
                "backup_id": backup_id,
                "removed_manifest": str(manifest_file),
                "retained_manifest": None,
                "deleted_chunks": 0,
            }

    delete = delete_backup

    # -------------------------------------------------------------- verify

    def verify_backup(self, backup_id: str) -> RestoreReport:
        with self._lock:
            manifest = self.require_backup(backup_id)
            errors: list[str] = []
            checked_chunks = 0
            total_bytes = 0

            for file_record in manifest["files"]:
                file_hash = hashlib.sha256()
                file_size = 0
                for ref in file_record["chunks"]:
                    chunk_id = ref["id"]
                    expected_length = int(ref["length"])
                    path = self.chunk_path(chunk_id)
                    checked_chunks += 1
                    if not path.is_file():
                        errors.append(
                            f"missing chunk {chunk_id} for {file_record['path']}"
                        )
                        continue
                    data = path.read_bytes()
                    if len(data) != expected_length:
                        errors.append(
                            f"length mismatch for chunk {chunk_id}: "
                            f"{len(data)} != {expected_length}"
                        )
                    if hashlib.sha256(data).hexdigest() != chunk_id:
                        errors.append(f"checksum mismatch for chunk {chunk_id}")
                    file_hash.update(data)
                    file_size += len(data)
                    total_bytes += len(data)

                if file_size != int(file_record["size"]):
                    errors.append(
                        f"size mismatch for {file_record['path']}: "
                        f"{file_size} != {file_record['size']}"
                    )
                if file_hash.hexdigest() != file_record["sha256"]:
                    errors.append(f"file checksum mismatch: {file_record['path']}")

            return RestoreReport(
                backup_id=backup_id,
                destination=None,
                files_restored=len(manifest["files"]),
                bytes_restored=total_bytes,
                chunks_verified=checked_chunks,
                ok=not errors,
                errors=tuple(errors),
            )

    # -------------------------------------------------------------- restore

    def read_backup(self, backup_id: str, *, verify: bool = True) -> dict[str, bytes]:
        """Reconstruct a backup in memory as ``{relative_path: bytes}``."""
        with self._lock:
            manifest = self.require_backup(backup_id)
            result: dict[str, bytes] = {}
            for file_record in manifest["files"]:
                pieces: list[bytes] = []
                for ref in file_record["chunks"]:
                    path = self.chunk_path(ref["id"])
                    if not path.is_file():
                        raise IntegrityError(
                            f"missing chunk {ref['id']} for {file_record['path']}"
                        )
                    data = path.read_bytes()
                    if verify and hashlib.sha256(data).hexdigest() != ref["id"]:
                        raise IntegrityError(f"corrupt chunk {ref['id']}")
                    pieces.append(data)
                content = b"".join(pieces)
                if verify and sha256_hex(content) != file_record["sha256"]:
                    raise IntegrityError(f"corrupt file {file_record['path']}")
                result[file_record["path"]] = content
            return result

    def restore_backup(
        self,
        backup_id: str,
        destination: str | Path,
        *,
        verify: bool = True,
    ) -> RestoreReport:
        """Reconstruct a backup into ``destination`` atomically per file."""
        destination_root = Path(destination).resolve()
        destination_root.mkdir(parents=True, exist_ok=True)
        with self._lock:
            manifest = self.require_backup(backup_id)
            errors: list[str] = []
            chunks_verified = 0
            bytes_restored = 0
            files_restored = 0

            for file_record in manifest["files"]:
                relative = self._safe_relative_path(file_record["path"])
                output_path = (destination_root / relative).resolve()
                if destination_root not in output_path.parents and output_path != destination_root:
                    raise IntegrityError(f"restore path escapes destination: {relative}")
                output_path.parent.mkdir(parents=True, exist_ok=True)
                temporary_path = output_path.with_name(
                    f".{output_path.name}.{os.getpid()}.tmp"
                )
                file_hash = hashlib.sha256()
                file_size = 0
                try:
                    with open(temporary_path, "wb") as output:
                        for ref in file_record["chunks"]:
                            chunk_id = ref["id"]
                            chunk_path = self.chunk_path(chunk_id)
                            chunks_verified += 1
                            if not chunk_path.is_file():
                                errors.append(
                                    f"missing chunk {chunk_id} for {relative}"
                                )
                                continue
                            data = chunk_path.read_bytes()
                            if verify and hashlib.sha256(data).hexdigest() != chunk_id:
                                errors.append(f"corrupt chunk {chunk_id} for {relative}")
                            output.write(data)
                            output.flush()
                            os.fsync(output.fileno())
                            file_hash.update(data)
                            file_size += len(data)
                    if errors:
                        continue
                    if file_size != int(file_record["size"]):
                        errors.append(f"size mismatch for {relative}")
                        continue
                    if file_hash.hexdigest() != file_record["sha256"]:
                        errors.append(f"checksum mismatch for {relative}")
                        continue
                    os.replace(temporary_path, output_path)
                    files_restored += 1
                    bytes_restored += file_size
                finally:
                    try:
                        temporary_path.unlink()
                    except FileNotFoundError:
                        pass

            report = RestoreReport(
                backup_id=backup_id,
                destination=str(destination_root),
                files_restored=files_restored,
                bytes_restored=bytes_restored,
                chunks_verified=chunks_verified,
                ok=not errors,
                errors=tuple(errors),
            )
            if errors:
                raise IntegrityError("; ".join(errors[:10]))
            return report

    restore = restore_backup

    # ------------------------------------------------------------- capacity

    def stats(self):
        from .gc import collect_stats

        return collect_stats(self)

    def reclaim(self, **kwargs: Any):
        from .gc import reclaim_repository

        return reclaim_repository(self, **kwargs)

    def maintain(
        self,
        *,
        baseline_bytes: int | None = None,
        max_growth_ratio: float = 0.15,
        target_waste_ratio: float = 0.10,
    ):
        """Run reclamation until the growth/waste contracts are met.

        The sweep is still full-scope and lossless.  It may delete only chunks
        absent from every active manifest; if the remaining live data itself
        exceeds the growth budget, the returned report makes that visible.
        """
        before = self.stats()
        baseline = baseline_bytes if baseline_bytes is not None else before.physical_bytes
        report = self.reclaim()
        after = self.stats()
        growth_ratio = after.growth_ratio(baseline)
        return {
            "reclaim": report.as_dict(),
            "stats_before": before.as_dict(),
            "stats_after": after.as_dict(),
            "baseline_bytes": baseline,
            "growth_ratio": round(growth_ratio, 6),
            "waste_ratio": round(after.waste_ratio, 6),
            "within_growth_budget": growth_ratio <= max_growth_ratio + 1e-9,
            "within_waste_budget": after.waste_ratio <= target_waste_ratio + 1e-9,
        }
