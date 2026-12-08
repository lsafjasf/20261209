"""End-to-end demonstration of interruption isolation and lossless reporting."""

from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path

from reliable_backup import (
    BackupRepository,
    MissingContentError,
)


def read_tree(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }


def crash_after_first_chunk(stage: str, index: int) -> None:
    if stage == "chunk" and index == 0:
        raise RuntimeError("simulated backup interruption")


def main() -> None:
    with tempfile.TemporaryDirectory() as raw_repo, tempfile.TemporaryDirectory() as raw_out:
        repo = BackupRepository(raw_repo, chunk_size=8, fsync=False)
        base = 5_000_000_000_000_000_000
        first = repo.backup(
            {"a": b"stable-A", "b": b"stable-B"}, snapshot_time=base
        )
        try:
            repo.backup(
                {"a": b"partial-new-A", "b": b"partial-new-B"},
                snapshot_time=base + 10,
                fault_injector=crash_after_first_chunk,
            )
        except RuntimeError as exc:
            interrupted = str(exc)
        else:
            interrupted = "not interrupted"

        destination = Path(raw_out) / "restored"
        restored = repo.restore(base + 10, destination)
        expected = {"a": b"stable-A", "b": b"stable-B"}
        diff = 0 if read_tree(destination) == expected else 1

        chunk = (
            Path(raw_repo)
            / "chunks"
            / hashlib.sha256(b"stable-A").hexdigest()
        )
        chunk.unlink()
        bad_bytes = None
        try:
            repo.restore(first.snapshot_time_ns, Path(raw_out) / "must-not-mix")
        except MissingContentError as exc:
            bad_bytes = {
                "missing_chunks": list(exc.missing_chunks),
                "missing_files": list(exc.missing_files),
                "affected_file_count": exc.affected_file_count,
            }

        print(
            json.dumps(
                {
                    "interruption": interrupted,
                    "committed_backups": [item.backup_id for item in repo.list_backups()],
                    "restore_diff": diff,
                    "missing_reported_losslessly": bad_bytes,
                    "restore_seconds": restored.elapsed_seconds,
                    "within_30_minutes": restored.within_30_minutes,
                    "peak_buffer_bytes": restored.peak_buffer_bytes,
                    "restored_exactly": diff == 0,
                },
                ensure_ascii=True,
                sort_keys=True,
            )
        )


if __name__ == "__main__":
    main()
