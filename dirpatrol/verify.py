"""Exact directory inspection against an immutable manifest."""

from __future__ import annotations

import os
import sqlite3
import stat
import time
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait

from .errors import InspectionIncomplete, ManifestError, UnsupportedEntryError
from .manifest import Manifest
from .model import Anomaly, Entry, InspectionReport, Kind, Status
from .stableio import DEFAULT_CHUNK_SIZE, ForegroundGate, observe_path


def _relative(parent: str, name: str) -> str:
    return f"{parent}/{name}" if parent else name


def _kind_from_mode(mode: int) -> Kind | None:
    if stat.S_ISREG(mode):
        return Kind.FILE
    if stat.S_ISDIR(mode):
        return Kind.DIRECTORY
    if stat.S_ISLNK(mode):
        return Kind.SYMLINK
    return None


def _compare(expected: Entry, actual: Entry) -> Status | str | None:
    if expected.kind is not actual.kind:
        return Status.TYPE_CHANGED
    if expected.kind is Kind.FILE:
        if expected.size != actual.size or expected.digest != actual.digest:
            return (
                f"content mismatch (manifest {expected.size} bytes, "
                f"scan {actual.size} bytes)"
            )
    elif expected.kind is Kind.SYMLINK:
        if expected.digest != actual.digest:
            return "symlink target mismatch"
    return None


class _Verifier:
    def __init__(
        self,
        manifest: Manifest,
        root: str,
        *,
        strict_paths: bool,
        workers: int,
        chunk_size: int,
        max_attempts: int,
        retry_delay: float,
        absence_confirmations: int,
        absence_grace: float,
        gate: ForegroundGate | None,
    ) -> None:
        self.manifest = manifest
        self.root = root
        self.strict_paths = strict_paths
        self.workers = max(1, workers)
        self.chunk_size = chunk_size
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay
        self.absence_confirmations = max(1, absence_confirmations)
        self.absence_grace = max(0.0, absence_grace)
        self.gate = gate
        self.conn = manifest.connection()
        self.checked = 0
        self.bytes_read = 0
        self.ignored_extra = 0
        self.anomalies: list[Anomaly] = []
        self.deferred: list[str] = []
        self.seen_pending: list[bytes] = []
        self._create_seen_table()

    def _create_seen_table(self) -> None:
        try:
            self.conn.execute("PRAGMA temp_store=FILE")
            self.conn.execute(
                "CREATE TEMP TABLE seen (path BLOB PRIMARY KEY) WITHOUT ROWID"
            )
        except sqlite3.Error as exc:
            raise ManifestError(f"cannot create verification index: {exc}") from exc

    def _mark_seen(self, path: str) -> None:
        self.seen_pending.append(os.fsencode(path))
        if len(self.seen_pending) >= 2_000:
            self._flush_seen()

    def _flush_seen(self) -> None:
        if not self.seen_pending:
            return
        self.conn.executemany(
            "INSERT OR IGNORE INTO temp.seen(path) VALUES (?)",
            ((path,) for path in self.seen_pending),
        )
        self.seen_pending.clear()

    def _record(self, expected: Entry, actual: Entry) -> None:
        self.checked += 1
        self._mark_seen(expected.path)
        difference = _compare(expected, actual)
        if difference is None:
            return
        status = difference if isinstance(difference, Status) else Status.CHANGED
        detail = difference if isinstance(difference, str) else None
        self.anomalies.append(
            Anomaly(
                path=expected.path,
                status=status,
                expected_kind=expected.kind,
                actual_kind=actual.kind,
                expected_digest=expected.digest,
                actual_digest=actual.digest,
                detail=detail,
            )
        )

    def _observe(self, absolute: str, relative: str) -> object:
        return observe_path(
            absolute,
            relative,
            chunk_size=self.chunk_size,
            max_attempts=self.max_attempts,
            retry_delay=self.retry_delay,
            gate=self.gate,
        )

    def _consume(
        self,
        future: Future[object],
        relative: str,
        expected: Entry,
    ) -> None:
        try:
            result = future.result()
        except UnsupportedEntryError:
            self.deferred.append(relative)
            return
        except OSError:
            self.deferred.append(relative)
            return
        if result is None:
            self.deferred.append(relative)
            return
        self.bytes_read += result.bytes_read
        self._record(expected, result.entry)

    def _unexpected(self, relative: str, kind: Kind | None, detail: str) -> None:
        if self.strict_paths:
            self.anomalies.append(
                Anomaly(
                    path=relative,
                    status=Status.UNEXPECTED,
                    actual_kind=kind,
                    detail=detail,
                )
            )
        else:
            self.ignored_extra += 1

    def _walk(
        self,
        pending: dict[Future[object], tuple[str, str, Entry]],
        stack: list[tuple[str, str]],
    ) -> None:
        limit = max(2, self.workers * 4)
        while stack:
            directory, relative_dir = stack.pop()
            try:
                iterator = os.scandir(directory)
            except OSError as exc:
                raise InspectionIncomplete([relative_dir or "."]) from exc
            with iterator:
                try:
                    for dirent in iterator:
                        absolute = dirent.path
                        relative = _relative(relative_dir, dirent.name)
                        try:
                            mode = dirent.stat(follow_symlinks=False).st_mode
                        except FileNotFoundError:
                            continue
                        except OSError:
                            self.deferred.append(relative)
                            continue
                        kind = _kind_from_mode(mode)
                        if kind is None:
                            raise UnsupportedEntryError(
                                f"{relative!r} has an unsupported file type"
                            )
                        expected = self.manifest.lookup(relative)
                        if expected is None:
                            self._unexpected(
                                relative,
                                kind,
                                "object is not present in the manifest",
                            )
                            if kind is Kind.DIRECTORY:
                                stack.append((absolute, relative))
                            continue

                        future = self._submit(pending, absolute, relative, expected)
                        if kind is Kind.DIRECTORY:
                            # Directories are cheap; consume immediately so the
                            # child tree is discovered without a large queue.
                            self._consume(future, relative, expected)
                            pending.pop(future, None)
                            stack.append((absolute, relative))
                        while len(pending) >= limit:
                            self._drain_one(pending)
                except OSError as exc:
                    raise InspectionIncomplete([relative_dir or "."]) from exc

        while pending:
            self._drain_one(pending)

    def _submit(
        self,
        pending: dict[Future[object], tuple[str, str, Entry]],
        absolute: str,
        relative: str,
        expected: Entry,
    ) -> Future[object]:
        future = self.executor.submit(self._observe, absolute, relative)
        pending[future] = (absolute, relative, expected)
        return future

    def _drain_one(
        self,
        pending: dict[Future[object], tuple[str, str, Entry]],
    ) -> None:
        done, _ = wait(pending, return_when=FIRST_COMPLETED)
        for future in done:
            absolute, relative, expected = pending.pop(future)
            self._consume(future, relative, expected)

    def _confirm_missing(self, expected: Entry) -> None:
        absolute = os.path.join(self.root, expected.path)
        last_error: OSError | None = None
        for attempt in range(self.absence_confirmations):
            if attempt:
                time.sleep(self.absence_grace)
            try:
                os.lstat(absolute)
            except FileNotFoundError:
                last_error = None
                continue
            except OSError as exc:
                last_error = exc
                continue
            # The path exists but was not seen in the tree walk (usually a
            # concurrent create/rename).  Observe it fully before deciding.
            try:
                result = self._observe(absolute, expected.path)
            except (OSError, UnsupportedEntryError):
                self.deferred.append(expected.path)
                return
            if result is None:
                self.deferred.append(expected.path)
                return
            self.bytes_read += result.bytes_read
            self._record(expected, result.entry)
            return
        if last_error is not None:
            self.deferred.append(expected.path)
            return
        self.checked += 1
        self.anomalies.append(
            Anomaly(
                path=expected.path,
                status=Status.MISSING,
                expected_kind=expected.kind,
                expected_digest=expected.digest,
                detail="path is absent after repeated confirmation",
            )
        )

    def _finish_missing(self) -> None:
        self._flush_seen()
        cursor = self.conn.execute(
            "SELECT e.path, e.kind, e.size, e.digest, e.target "
            "FROM entries AS e "
            "LEFT JOIN temp.seen AS s ON s.path = e.path "
            "WHERE s.path IS NULL ORDER BY e.path"
        )
        while rows := cursor.fetchmany(1_000):
            for path, kind, size, digest, target in rows:
                expected = Entry(
                    path=os.fsdecode(path),
                    kind=Kind(kind),
                    size=size,
                    digest=digest,
                    target=os.fsdecode(target) if target is not None else None,
                )
                self._confirm_missing(expected)
                self._mark_seen(expected.path)
        self._flush_seen()

    def run(self) -> InspectionReport:
        before = time.monotonic()
        pending: dict[Future[object], tuple[str, str, Entry]] = {}
        stack: list[tuple[str, str]] = [(self.root, "")]
        with ThreadPoolExecutor(
            max_workers=self.workers, thread_name_prefix="dirpatrol-verify"
        ) as executor:
            self.executor = executor
            self._walk(pending, stack)
        self._finish_missing()
        elapsed = time.monotonic() - before
        self.anomalies.sort(key=lambda item: item.path)
        deferred = tuple(sorted(set(self.deferred) - set(
            anomaly.path for anomaly in self.anomalies
        )))
        return InspectionReport(
            manifest_path=str(self.manifest.path),
            expected_entries=self.manifest.expected_entries,
            checked_objects=self.checked,
            bytes_read=self.bytes_read,
            elapsed_seconds=elapsed,
            anomalies=tuple(self.anomalies),
            deferred_paths=deferred,
            ignored_extra_paths=self.ignored_extra,
            complete=bool(
                not deferred
                and self.checked >= self.manifest.expected_entries
            ),
        )


def verify_directory(
    root: str | os.PathLike[str],
    manifest: Manifest | str | os.PathLike[str],
    *,
    strict_paths: bool = False,
    workers: int = 4,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    max_attempts: int = 3,
    retry_delay: float = 0.02,
    absence_confirmations: int = 2,
    absence_grace: float = 0.02,
    gate: ForegroundGate | None = None,
    raise_on_incomplete: bool = False,
) -> InspectionReport:
    """Verify every manifest object without weakening content checks."""

    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if max_attempts <= 0:
        raise ValueError("max_attempts must be positive")
    if retry_delay < 0 or absence_grace < 0:
        raise ValueError("retry delays must not be negative")
    root_abs = os.path.abspath(os.fspath(root))
    try:
        root_stat = os.lstat(root_abs)
    except OSError as exc:
        raise InspectionIncomplete(["."]) from exc
    if not stat.S_ISDIR(root_stat.st_mode):
        raise ManifestError(f"root is not a directory: {root_abs}")

    owns_manifest = not isinstance(manifest, Manifest)
    opened = Manifest(manifest) if owns_manifest else manifest
    try:
        verifier = _Verifier(
            opened,
            root_abs,
            strict_paths=strict_paths,
            workers=workers,
            chunk_size=chunk_size,
            max_attempts=max_attempts,
            retry_delay=retry_delay,
            absence_confirmations=absence_confirmations,
            absence_grace=absence_grace,
            gate=gate,
        )
        report = verifier.run()
    finally:
        if owns_manifest:
            opened.close()
    if raise_on_incomplete and report.deferred_paths:
        raise InspectionIncomplete(list(report.deferred_paths))
    return report

