"""Build a complete manifest from a live directory."""

from __future__ import annotations

import os
import stat
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from pathlib import Path

from .errors import ManifestError, SnapshotIncomplete, UnsupportedEntryError
from .manifest import ManifestWriter
from .model import SnapshotResult
from .stableio import DEFAULT_CHUNK_SIZE, ForegroundGate, observe_path


def _relative(parent: str, name: str) -> str:
    return f"{parent}/{name}" if parent else name


def _is_excluded(path: str, excluded: frozenset[str]) -> bool:
    if path in excluded:
        return True
    # SQLite may create a short-lived lock/journal next to the destination.
    return any(path == item + suffix for item in excluded for suffix in ("-journal", "-wal", "-shm"))


def _drain_one(
    pending: dict[Future[object], tuple[str, str]],
    writer: ManifestWriter,
    deferred: list[str],
) -> None:
    done, _ = wait(pending, return_when=FIRST_COMPLETED)
    for future in done:
        absolute, relative = pending.pop(future)
        try:
            result = future.result()
        except UnsupportedEntryError:
            raise
        except OSError:
            deferred.append(relative)
            continue
        if result is None:
            if os.path.lexists(absolute):
                deferred.append(relative)
            continue
        writer.add(result.entry)


def _walk_and_hash(
    root: str,
    writer: ManifestWriter,
    *,
    workers: int,
    chunk_size: int,
    max_attempts: int,
    retry_delay: float,
    gate: ForegroundGate | None,
    excluded: frozenset[str],
) -> None:
    pending: dict[Future[object], tuple[str, str]] = {}
    deferred: list[str] = []
    stack: list[tuple[str, str]] = [(root, "")]
    in_flight_limit = max(2, workers * 4)

    with ThreadPoolExecutor(
        max_workers=max(1, workers), thread_name_prefix="dirpatrol-hash"
    ) as executor:
        while stack:
            directory, relative_dir = stack.pop()
            try:
                iterator = os.scandir(directory)
            except OSError as exc:
                raise SnapshotIncomplete(
                    [relative_dir or "."]
                ) from exc

            with iterator:
                for dirent in iterator:
                    absolute = dirent.path
                    if _is_excluded(absolute, excluded):
                        continue
                    relative = _relative(relative_dir, dirent.name)
                    try:
                        mode = dirent.stat(follow_symlinks=False).st_mode
                    except FileNotFoundError:
                        # A concurrent deletion is not a false negative: the
                        # object is absent by the time this pass observes it.
                        continue
                    except OSError as exc:
                        raise SnapshotIncomplete([relative]) from exc

                    if stat.S_ISDIR(mode):
                        try:
                            observed = observe_path(
                                absolute,
                                relative,
                                chunk_size=chunk_size,
                                max_attempts=max_attempts,
                                retry_delay=retry_delay,
                                gate=gate,
                            )
                        except UnsupportedEntryError:
                            raise
                        if observed is None:
                            deferred.append(relative)
                        else:
                            writer.add(observed.entry)
                        stack.append((absolute, relative))
                        continue

                    future = executor.submit(
                        observe_path,
                        absolute,
                        relative,
                        chunk_size=chunk_size,
                        max_attempts=max_attempts,
                        retry_delay=retry_delay,
                        gate=gate,
                    )
                    pending[future] = (absolute, relative)
                    while len(pending) >= in_flight_limit:
                        _drain_one(pending, writer, deferred)

        while pending:
            _drain_one(pending, writer, deferred)

    if deferred:
        raise SnapshotIncomplete(deferred)


def build_manifest(
    root: str | os.PathLike[str],
    destination: str | os.PathLike[str],
    *,
    workers: int = 4,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    max_attempts: int = 3,
    retry_delay: float = 0.02,
    gate: ForegroundGate | None = None,
) -> SnapshotResult:
    """Hash every supported object and atomically publish an exact manifest.

    If any object keeps changing or cannot be read, no manifest is published.
    Callers may retry later; this is deliberately a deferral, never a partial
    catalog that could later cause false negatives.
    """

    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if max_attempts <= 0:
        raise ValueError("max_attempts must be positive")
    if retry_delay < 0:
        raise ValueError("retry_delay must not be negative")
    root_abs = os.path.abspath(os.fspath(root))
    try:
        root_stat = os.lstat(root_abs)
    except OSError as exc:
        raise ManifestError(f"cannot inspect root {root_abs!r}: {exc}") from exc
    if not stat.S_ISDIR(root_stat.st_mode):
        raise ManifestError(f"root is not a directory: {root_abs}")

    destination_path = Path(destination).absolute()
    started = time.monotonic()
    writer = ManifestWriter(destination_path, root_abs)
    excluded = frozenset(
        {
            os.path.abspath(destination_path),
            os.path.abspath(writer.temp_path),
        }
    )
    try:
        _walk_and_hash(
            root_abs,
            writer,
            workers=workers,
            chunk_size=chunk_size,
            max_attempts=max_attempts,
            retry_delay=retry_delay,
            gate=gate,
            excluded=excluded,
        )
        writer.publish()
    except BaseException:
        writer.abort()
        raise

    elapsed = time.monotonic() - started
    return SnapshotResult(
        manifest_path=str(destination_path),
        entries=writer._entries,
        files=writer._files,
        bytes_read=writer._bytes,
        elapsed_seconds=elapsed,
    )

