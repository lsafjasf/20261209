"""Manifest-reachability garbage collection.

Ownership is derived from committed manifests, never from mutable reference
counters.  A chunk is swept only after one full scan proves that no active
backup references it.  Shared chunks therefore survive deletion of any one
backup.
"""

from __future__ import annotations

import os
import time
from dataclasses import replace
from typing import TYPE_CHECKING, Callable

from .manifest import load_manifest
from .stats import ReclaimReport, RepositoryStats, directory_size

if TYPE_CHECKING:
    from .repository import DedupBackupRepository

ProgressCallback = Callable[[int, int, int], None]


def _live_chunk_map_locked(repo: "DedupBackupRepository") -> dict[str, int]:
    live: dict[str, int] = {}
    for manifest_path in sorted(repo.manifests_dir.glob("*.json")):
        manifest = load_manifest(repo.root, manifest_path.stem)
        for file_record in manifest.get("files", []):
            for ref in file_record.get("chunks", []):
                chunk_id = str(ref["id"])
                length = int(ref["length"])
                previous = live.get(chunk_id)
                if previous is not None and previous != length:
                    raise ValueError(
                        f"chunk {chunk_id} has conflicting lengths "
                        f"{previous} and {length}"
                    )
                live[chunk_id] = length
    return live


def _scan_locked(
    repo: "DedupBackupRepository",
) -> tuple[RepositoryStats, list[tuple[str, str, int]]]:
    live = _live_chunk_map_locked(repo)
    manifest_bytes = 0
    backup_count = 0
    file_count = 0
    logical_bytes = 0

    for manifest_path in sorted(repo.manifests_dir.glob("*.json")):
        if not manifest_path.is_file():
            continue
        manifest_bytes += manifest_path.stat().st_size
        manifest = load_manifest(repo.root, manifest_path.stem)
        backup_count += 1
        file_count += int(manifest.get("file_count", len(manifest.get("files", []))))
        logical_bytes += int(manifest.get("total_bytes", 0))

    chunk_file_count = 0
    chunk_store_bytes = 0
    live_bytes = 0
    garbage_chunk_count = 0
    garbage_chunk_bytes = 0
    temp_bytes = 0
    candidates: list[tuple[str, str, int]] = []

    with os.scandir(repo.chunks_dir) as shard_entries:
        for shard_entry in shard_entries:
            if not shard_entry.is_dir(follow_symlinks=False):
                continue
            if shard_entry.name.startswith("."):
                continue
            with os.scandir(shard_entry.path) as chunk_entries:
                for entry in chunk_entries:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    size = entry.stat(follow_symlinks=False).st_size
                    if entry.name.startswith("."):
                        temp_bytes += size
                        continue
                    chunk_store_bytes += size
                    if len(shard_entry.name) == 2 and len(entry.name) == 62:
                        chunk_file_count += 1
                        chunk_id = shard_entry.name + entry.name
                        if chunk_id in live:
                            live_bytes += size
                        else:
                            garbage_chunk_count += 1
                            garbage_chunk_bytes += size
                            candidates.append((chunk_id, entry.path, size))
                    else:
                        temp_bytes += size

    temp_bytes += directory_size(repo.temp_dir)
    lock_bytes = repo.lock_path.stat().st_size if repo.lock_path.exists() else 0
    stats = RepositoryStats(
        root=str(repo.root),
        backup_count=backup_count,
        file_count=file_count,
        logical_bytes=logical_bytes,
        chunk_file_count=chunk_file_count,
        chunk_store_bytes=chunk_store_bytes,
        live_chunk_count=len(live),
        live_bytes=live_bytes,
        manifest_bytes=manifest_bytes,
        trash_bytes=directory_size(repo.trash_dir),
        temp_bytes=temp_bytes,
        lock_bytes=lock_bytes,
        garbage_chunk_count=garbage_chunk_count,
        garbage_chunk_bytes=garbage_chunk_bytes,
    )
    return stats, candidates


def collect_stats(repo: "DedupBackupRepository") -> RepositoryStats:
    with repo._lock:
        return _scan_locked(repo)[0]


def _remove_auxiliary_files(
    repo: "DedupBackupRepository", purge_trash: bool, purge_temp: bool
) -> tuple[int, int]:
    purged_trash = 0
    purged_temp = 0
    if purge_trash and repo.trash_dir.exists():
        for path in repo.trash_dir.rglob("*"):
            if path.is_file():
                path.unlink()
                purged_trash += 1
    if purge_temp and repo.temp_dir.exists():
        for path in repo.temp_dir.rglob("*"):
            if path.is_file():
                path.unlink()
                purged_temp += 1
    if purge_temp and repo.chunks_dir.exists():
        for shard in os.scandir(repo.chunks_dir):
            if not shard.is_dir(follow_symlinks=False):
                continue
            with os.scandir(shard.path) as entries:
                for entry in entries:
                    if (
                        entry.is_file(follow_symlinks=False)
                        and entry.name.startswith(".")
                        and entry.name.endswith(".tmp")
                    ):
                        os.unlink(entry.path)
                        purged_temp += 1
    if purge_temp and repo.manifests_dir.exists():
        for entry in os.scandir(repo.manifests_dir):
            if (
                entry.is_file(follow_symlinks=False)
                and entry.name.startswith(".")
                and entry.name.endswith(".tmp")
            ):
                os.unlink(entry.path)
                purged_temp += 1
    return purged_trash, purged_temp


def reclaim_repository(
    repo: "DedupBackupRepository",
    *,
    max_deleted_bytes: int | None = None,
    max_chunks: int | None = None,
    deadline: float | None = None,
    dry_run: bool = False,
    purge_trash: bool = True,
    purge_temp: bool = True,
    progress: ProgressCallback | None = None,
) -> ReclaimReport:
    """Sweep chunks absent from every active manifest."""
    if max_deleted_bytes is not None and max_deleted_bytes < 0:
        raise ValueError("max_deleted_bytes must be non-negative")
    if max_chunks is not None and max_chunks < 0:
        raise ValueError("max_chunks must be non-negative")

    started = time.perf_counter()
    with repo._lock:
        scan_started = time.perf_counter()
        stats_before, candidates = _scan_locked(repo)
        stats_before_dict = stats_before.as_dict()
        scan_seconds = time.perf_counter() - scan_started
        candidate_bytes = stats_before.garbage_chunk_bytes

        deleted_chunks = 0
        deleted_bytes = 0
        stopped_by_limit = False
        unlink_started = time.perf_counter()

        if not dry_run:
            for _chunk_id, path, size in candidates:
                if max_chunks is not None and deleted_chunks >= max_chunks:
                    stopped_by_limit = True
                    break
                if (
                    max_deleted_bytes is not None
                    and deleted_bytes + size > max_deleted_bytes
                ):
                    stopped_by_limit = True
                    break
                if deadline is not None and time.perf_counter() >= deadline:
                    stopped_by_limit = True
                    break
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    continue
                deleted_chunks += 1
                deleted_bytes += size
                if progress is not None:
                    progress(deleted_chunks, deleted_bytes, len(candidates))

            for shard in repo.chunks_dir.iterdir():
                if shard.is_dir() and not shard.name.startswith("."):
                    try:
                        shard.rmdir()
                    except OSError:
                        pass

        unlink_seconds = time.perf_counter() - unlink_started
        purged_trash, purged_temp = (
            (0, 0) if dry_run else _remove_auxiliary_files(
                repo, purge_trash, purge_temp
            )
        )

        stats_after = replace(
            stats_before,
            chunk_file_count=stats_before.chunk_file_count - deleted_chunks,
            chunk_store_bytes=stats_before.chunk_store_bytes - deleted_bytes,
            garbage_chunk_count=0 if not dry_run else stats_before.garbage_chunk_count,
            garbage_chunk_bytes=0 if not dry_run else stats_before.garbage_chunk_bytes,
            trash_bytes=0 if purge_trash and not dry_run else stats_before.trash_bytes,
            temp_bytes=(
                0 if purge_temp and not dry_run else stats_before.temp_bytes
            ),
        )
        elapsed = time.perf_counter() - started

        return ReclaimReport(
            elapsed_seconds=elapsed,
            scan_seconds=scan_seconds,
            unlink_seconds=unlink_seconds,
            manifests_scanned=stats_before.backup_count,
            chunks_scanned=stats_before.chunk_file_count,
            live_chunks=stats_before.live_chunk_count,
            candidate_chunks=len(candidates),
            candidate_bytes=candidate_bytes,
            deleted_chunks=deleted_chunks,
            deleted_bytes=deleted_bytes,
            purged_trash_files=purged_trash,
            purged_temp_files=purged_temp,
            dry_run=dry_run,
            stopped_by_limit=stopped_by_limit,
            stats_before=stats_before_dict,
            stats_after=stats_after.as_dict(),
        )
