"""Directory release manager.

Layout under the store root::

    blobs/                 content-addressed payload blobs
    versions/<version>/    immutable, complete published trees
    manifests/<version>.json.gz
    staging/               invisible builds (safe to discard)
    tmp/                   atomic-write temporaries
    locks/<version>.lock   shared by snapshots, exclusive for reclamation
    state.json             the single visibility switch
    current -> versions/<version>

Visibility is changed by one ``os.replace`` of ``state.json`` (plus one
atomic symlink replacement for direct-path consumers).  Version trees are
never modified after publication; files are hard links into the blob store,
so unchanged content is shared by every retained version.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import stat
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Mapping

from .errors import (
    IntegrityError,
    ManagerClosedError,
    NoReleaseError,
    PublishError,
    ReleaseError,
    RollbackError,
    UnknownVersionError,
    UnsupportedSourceError,
)
from .fsutil import (
    atomic_write,
    copy_or_link,
    fsync_dir,
    remove_tree,
    safe_relpath,
    temp_name,
)
from .manifest import (
    blob_key,
    compute_tree_digest,
    decode_manifest,
    encode_manifest,
    hash_file,
    referenced_blobs,
)
from .model import DiskStats, GCStats, ReleaseInfo
from .snapshot import Snapshot

_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_STATE_FORMAT = 1


class ReleaseManager:
    """Publish immutable directory versions and switch them atomically."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        retain_versions: int = 2,
        history_limit: int = 32,
        auto_gc: bool = True,
        gc_interval: float = 0.25,
        lock_timeout: float = 30.0,
        sync: bool = True,
    ) -> None:
        self.root = Path(root)
        self.retain_versions = max(1, int(retain_versions))
        self.history_limit = max(self.retain_versions, int(history_limit))
        self.gc_interval = max(0.01, float(gc_interval))
        self.lock_timeout = float(lock_timeout)
        self.sync = bool(sync)

        self._writer_mutex = threading.RLock()
        self._closed = False
        self._failpoint: str | None = None
        self.last_switch_seconds = 0.0
        self.last_prepare_seconds = 0.0

        self._ensure_layout()
        self._gc_event = threading.Event()
        self._stop_event = threading.Event()
        self._gc_thread: threading.Thread | None = None

        self._recover()
        if auto_gc:
            self._gc_thread = threading.Thread(
                target=self._gc_loop,
                name="saferelease-gc",
                daemon=True,
            )
            self._gc_thread.start()
            self._request_gc()

    # ------------------------------------------------------------------
    # layout
    # ------------------------------------------------------------------

    @property
    def state_path(self) -> Path:
        return self.root / "state.json"

    @property
    def current_path(self) -> Path:
        return self.root / "current"

    def _ensure_layout(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        for name in ("blobs", "versions", "manifests", "staging", "tmp", "locks"):
            (self.root / name).mkdir(exist_ok=True)

    def _version_dir(self, version: str) -> Path:
        return self.root / "versions" / version

    def _manifest_path(self, version: str) -> Path:
        return self.root / "manifests" / f"{version}.json.gz"

    def _version_lock_path(self, version: str) -> Path:
        return self.root / "locks" / f"{version}.lock"

    def _check_open(self) -> None:
        if self._closed:
            raise ManagerClosedError("release manager is closed")

    # ------------------------------------------------------------------
    # writer serialisation (threads and processes)
    # ------------------------------------------------------------------

    @contextmanager
    def _write_lock(self, timeout: float | None = None, *, recover: bool = True):
        self._check_open()
        with self._writer_mutex:
            fd = os.open(
                str(self.root / "locks" / "writer.lock"),
                os.O_RDWR | os.O_CREAT,
                0o644,
            )
            deadline = time.monotonic() + (
                self.lock_timeout if timeout is None else timeout
            )
            try:
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise ReleaseError("timed out waiting for writer lock")
                        time.sleep(0.005)
                if recover:
                    self._recover_locked()
                yield
            finally:
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)

    # ------------------------------------------------------------------
    # state persistence
    # ------------------------------------------------------------------

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {
            "format": _STATE_FORMAT,
            "current": None,
            "previous": None,
            "next_seq": 1,
            "releases": [],
        }

    def _read_state(self) -> dict[str, Any]:
        try:
            with open(self.state_path, "rb") as handle:
                raw = handle.read()
        except FileNotFoundError:
            return self._empty_state()
        try:
            state = json.loads(raw)
        except ValueError as exc:
            raise IntegrityError(f"malformed state file: {exc}") from exc
        if not isinstance(state, dict):
            raise IntegrityError("state file is not an object")
        if state.get("format") != _STATE_FORMAT:
            raise IntegrityError("unsupported state format")
        if not isinstance(state.get("releases"), list):
            raise IntegrityError("malformed release history")
        return state

    def _save_state_locked(self, state: dict[str, Any]) -> None:
        raw = json.dumps(
            state, separators=(",", ":"), sort_keys=True
        ).encode("ascii")
        atomic_write(
            str(self.state_path),
            raw,
            str(self.root / "tmp"),
            fsync=self.sync,
        )

    @staticmethod
    def _record_for(state: dict[str, Any], version: str) -> dict[str, Any] | None:
        for record in state["releases"]:
            if record.get("version") == version:
                return record
        return None

    # ------------------------------------------------------------------
    # current-version link and commit
    # ------------------------------------------------------------------

    def _update_current_link(self, version: str | None) -> None:
        tmp = temp_name(str(self.root / "tmp"), "current")
        try:
            if version is None:
                try:
                    os.unlink(self.current_path)
                except FileNotFoundError:
                    pass
            else:
                os.symlink(f"versions/{version}", tmp)
                os.replace(tmp, self.current_path)
        finally:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
        fsync_dir(str(self.root))

    def _commit_state(
        self, state: dict[str, Any], version: str | None
    ) -> float:
        """Atomically expose *version* and return the switch duration."""
        started = time.perf_counter()
        self._save_state_locked(state)
        try:
            self._update_current_link(version)
        except OSError:
            # state.json is authoritative and already committed.  The
            # convenience symlink will be repaired by the next recovery.
            pass
        elapsed = time.perf_counter() - started
        self.last_switch_seconds = elapsed
        return elapsed

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------

    def _recover(self) -> None:
        with self._write_lock():
            pass

    def _recover_locked(self) -> None:
        """Discard invisible debris and repair the visible pointer."""
        for name in os.listdir(self.root / "staging"):
            remove_tree(str(self.root / "staging" / name))

        if not self.state_path.exists():
            self._save_state_locked(self._empty_state())

        state = self._read_state()
        current = state.get("current")
        if current is not None and not self._version_complete(current):
            fallback = None
            for record in reversed(
                sorted(state["releases"], key=lambda item: item["seq"])
            ):
                version = record["version"]
                if version != current and self._version_complete(version):
                    fallback = version
                    break
            state["previous"] = current
            state["current"] = fallback
            self._save_state_locked(state)
        try:
            if state.get("current") is None:
                self._update_current_link(None)
            else:
                self._update_current_link(state["current"])
        except OSError:
            pass

    def _version_complete(self, version: str, *, verify_files: bool = False) -> bool:
        version_dir = self._version_dir(version)
        manifest_path = self._manifest_path(version)
        if not version_dir.is_dir() or not manifest_path.is_file():
            return False
        if not verify_files:
            return True
        try:
            manifest = decode_manifest(manifest_path.read_bytes())
            self._verify_tree(str(version_dir), manifest["entries"])
        except (OSError, ValueError, KeyError, IntegrityError):
            return False
        return True

    def _verify_tree(self, version_dir: str, entries: list[list[Any]]) -> None:
        for entry in entries:
            kind, rel = entry[0], entry[1]
            path = os.path.join(version_dir, rel)
            try:
                st = os.stat(path, follow_symlinks=False)
            except FileNotFoundError:
                raise IntegrityError(f"missing entry: {rel}")
            if kind == "d":
                if not stat.S_ISDIR(st.st_mode):
                    raise IntegrityError(f"not a directory: {rel}")
            elif kind == "f":
                if not stat.S_ISREG(st.st_mode) or st.st_size != int(entry[3]):
                    raise IntegrityError(f"bad file: {rel}")
            elif kind == "l":
                if (
                    not stat.S_ISLNK(st.st_mode)
                    or os.readlink(path) != entry[2]
                ):
                    raise IntegrityError(f"not a symlink: {rel}")
            else:
                raise IntegrityError(f"unknown entry type: {kind}")

    # ------------------------------------------------------------------
    # publish
    # ------------------------------------------------------------------

    def _check_failpoint(self, name: str) -> None:
        if self._failpoint == name:
            raise PublishError(f"injected failure at {name}")

    def _next_version(self, state: dict[str, Any]) -> tuple[str, int]:
        seq = int(state.get("next_seq", 1))
        while True:
            candidate = f"release-{seq:08d}"
            if (
                not self._version_dir(candidate).exists()
                and self._record_for(state, candidate) is None
            ):
                return candidate, seq
            seq += 1

    def publish(
        self,
        source: str | os.PathLike[str] | Mapping[str, bytes],
        *,
        version: str | None = None,
        _failpoint: str | None = None,
    ) -> ReleaseInfo:
        """Build *source* invisibly, then switch to it in one atomic step."""
        self._check_open()
        self._failpoint = _failpoint
        staging: str | None = None
        renamed = False
        committed = False
        manifest_written = False
        try:
            with self._write_lock():
                started = time.perf_counter()
                state = self._read_state()
                if version is None:
                    version, seq = self._next_version(state)
                else:
                    if not _VERSION_RE.match(version):
                        raise PublishError(f"invalid version id: {version!r}")
                    if (
                        self._version_dir(version).exists()
                        or self._record_for(state, version) is not None
                    ):
                        raise PublishError(f"version already exists: {version}")
                    seq = int(state.get("next_seq", 1))
                created = time.time()
                staging = temp_name(str(self.root / "staging"), version)
                os.mkdir(staging)

                if isinstance(source, Mapping):
                    entries = self._build_from_mapping(source, staging)
                else:
                    entries = self._build_from_path(Path(source), staging)
                entries.sort(key=lambda item: item[1])
                self._check_failpoint("before_swap")
                digest = compute_tree_digest(entries)
                total_bytes = sum(int(e[3]) for e in entries if e[0] == "f")
                file_count = sum(1 for e in entries if e[0] == "f")
                manifest = {
                    "format": 1,
                    "version": version,
                    "seq": seq,
                    "created": created,
                    "tree_digest": digest,
                    "total_bytes": total_bytes,
                    "file_count": file_count,
                    "entries": entries,
                }

                if self.sync:
                    self._fsync_tree(staging)
                self._verify_tree(staging, entries)

                atomic_write(
                    str(self._manifest_path(version)),
                    encode_manifest(manifest),
                    str(self.root / "tmp"),
                    fsync=self.sync,
                )
                manifest_written = True
                os.rename(staging, str(self._version_dir(version)))
                staging = None
                renamed = True
                fsync_dir(str(self.root / "versions"))
                self._check_failpoint("before_commit")

                old_current = state.get("current")
                state["previous"] = old_current
                state["current"] = version
                state["next_seq"] = max(
                    int(state.get("next_seq", 1)), seq + 1
                )
                state["releases"].append(
                    {
                        "version": version,
                        "seq": seq,
                        "created": created,
                        "tree_digest": digest,
                        "total_bytes": total_bytes,
                        "file_count": file_count,
                    }
                )
                self._trim_history(state)
                switch_seconds = self._commit_state(state, version)
                committed = True
                prepare_seconds = time.perf_counter() - started - switch_seconds
                self.last_prepare_seconds = prepare_seconds
                self._request_gc()
                return ReleaseInfo(
                    version=version,
                    seq=seq,
                    created=created,
                    tree_digest=digest,
                    total_bytes=total_bytes,
                    file_count=file_count,
                    switch_seconds=switch_seconds,
                    prepare_seconds=prepare_seconds,
                )
        finally:
            self._failpoint = None
            if not committed:
                if staging is not None:
                    remove_tree(staging)
                if renamed:
                    remove_tree(str(self._version_dir(version or "")))
                if manifest_written:
                    try:
                        self._manifest_path(version or "").unlink()
                    except FileNotFoundError:
                        pass

    def _trim_history(self, state: dict[str, Any]) -> None:
        releases = list(state["releases"])
        if len(releases) <= self.history_limit:
            return
        keep = releases[-self.history_limit :]
        pinned = [
            record
            for record in releases
            if record["version"] in (state.get("current"), state.get("previous"))
            and all(item["version"] != record["version"] for item in keep)
        ]
        state["releases"] = (pinned + keep) if pinned else keep

    def _fsync_tree(self, root: str) -> None:
        dirs: list[str] = []
        for current, _, _ in os.walk(root):
            dirs.append(current)
        for directory in reversed(dirs):
            fsync_dir(directory)

    def _build_from_path(self, source: Path, staging: str) -> list[list[Any]]:
        try:
            source_real = source.resolve(strict=True)
        except FileNotFoundError:
            raise PublishError(f"source does not exist: {source}") from None
        if not source_real.is_dir():
            raise PublishError(f"source is not a directory: {source}")
        root_real = self.root.resolve()
        if source_real == root_real or root_real in source_real.parents:
            raise PublishError("source must be outside the release store")

        entries: list[list[Any]] = []
        first_file = [False]

        def visit(src_dir: Path, rel_dir: str, dst_dir: str) -> None:
            try:
                children = sorted(os.scandir(src_dir), key=lambda e: e.name)
            except OSError as exc:
                raise PublishError(f"cannot list {src_dir}: {exc}") from exc
            for child in children:
                rel = f"{rel_dir}/{child.name}" if rel_dir else child.name
                dst = os.path.join(dst_dir, child.name)
                try:
                    if child.is_symlink():
                        target = os.readlink(child.path)
                        os.symlink(target, dst)
                        entries.append(["l", rel, target])
                    elif child.is_dir(follow_symlinks=False):
                        os.mkdir(dst)
                        entries.append(["d", rel])
                        visit(Path(child.path), rel, dst)
                    elif child.is_file(follow_symlinks=False):
                        key, size, mode = self._ingest_file(child.path)
                        copy_or_link(str(self.root / "blobs" / key), dst)
                        entries.append(["f", rel, key, size, mode])
                        if not first_file[0]:
                            first_file[0] = True
                            self._check_failpoint("after_first_file")
                    else:
                        raise UnsupportedSourceError(
                            f"unsupported file type: {child.path}"
                        )
                except UnsupportedSourceError:
                    raise
                except (OSError, ValueError) as exc:
                    raise PublishError(f"cannot include {rel}: {exc}") from exc

        visit(source_real, "", staging)
        return entries

    def _build_from_mapping(
        self, source: Mapping[str, bytes], staging: str
    ) -> list[list[Any]]:
        entries: list[list[Any]] = []
        made_dirs: set[str] = set()
        for index, (raw_path, data) in enumerate(source.items()):
            if not isinstance(data, (bytes, bytearray, memoryview)):
                raise TypeError(f"mapping value for {raw_path!r} is not bytes")
            try:
                rel = safe_relpath(str(raw_path))
            except ValueError as exc:
                raise PublishError(str(exc)) from exc
            parts = rel.split("/")
            parent = ""
            for part in parts[:-1]:
                parent = f"{parent}/{part}" if parent else part
                if parent not in made_dirs:
                    os.mkdir(os.path.join(staging, parent))
                    entries.append(["d", parent])
                    made_dirs.add(parent)
            key, size, mode = self._ingest_bytes(bytes(data))
            copy_or_link(str(self.root / "blobs" / key), os.path.join(staging, rel))
            entries.append(["f", rel, key, size, mode])
            if index == 0:
                self._check_failpoint("after_first_file")
        return entries

    def _ingest_file(self, source: str) -> tuple[str, int, int]:
        digest, size = hash_file(source)
        mode = stat.S_IMODE(os.stat(source).st_mode)
        key = blob_key(digest, mode)
        target = str(self.root / "blobs" / key)
        if os.path.exists(target):
            return key, size, mode

        tmp = temp_name(str(self.root / "tmp"), "blob")
        try:
            copied = 0
            digest2 = hashlib.sha256()
            with open(source, "rb") as reader, open(tmp, "wb") as writer:
                while True:
                    chunk = reader.read(1024 * 1024)
                    if not chunk:
                        break
                    writer.write(chunk)
                    digest2.update(chunk)
                    copied += len(chunk)
                writer.flush()
                if self.sync:
                    os.fsync(writer.fileno())
            if copied != size or digest2.hexdigest() != digest:
                raise PublishError(f"source changed during publish: {source}")
            return self._publish_blob(tmp, mode, size, digest)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def _ingest_bytes(self, data: bytes) -> tuple[str, int, int]:
        size = len(data)
        mode = 0o644
        digest = hashlib.sha256(data).hexdigest()
        key = blob_key(digest, mode)
        target = str(self.root / "blobs" / key)
        if os.path.exists(target):
            return key, size, mode

        tmp = temp_name(str(self.root / "tmp"), "blob")
        try:
            with open(tmp, "wb") as writer:
                writer.write(data)
                writer.flush()
                if self.sync:
                    os.fsync(writer.fileno())
            return self._publish_blob(tmp, mode, size, digest)
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def _publish_blob(
        self, tmp: str, mode: int, size: int, digest: str
    ) -> tuple[str, int, int]:
        key = blob_key(digest, mode)
        target = str(self.root / "blobs" / key)
        os.chmod(tmp, mode)
        os.replace(tmp, target)
        fsync_dir(str(self.root / "blobs"))
        return key, size, mode

    # ------------------------------------------------------------------
    # consistent reads
    # ------------------------------------------------------------------

    def current(self) -> ReleaseInfo | None:
        """Metadata of the currently visible version, if any."""
        self._check_open()
        state = self._read_state()
        version = state.get("current")
        if version is None:
            return None
        record = self._record_for(state, version)
        if record is None:
            raise IntegrityError(f"current version {version} has no history record")
        return ReleaseInfo.from_record(
            record, available=self._version_complete(version)
        )

    def releases(self) -> list[ReleaseInfo]:
        """Retained release history, newest first."""
        self._check_open()
        state = self._read_state()
        records = sorted(state["releases"], key=lambda item: item["seq"])
        tests = [
            ReleaseInfo.from_record(
                record, available=self._version_complete(record["version"])
            )
            for record in records
        ]
        return list(reversed(tests))

    def snapshot(self, version: str | None = None) -> Snapshot:
        """Pin one complete version and return a consistent reader.

        The returned object is both a context manager and a snapshot; call
        :meth:`Snapshot.close` (or use ``with``) when finished.  Version
        directories are immutable, so files read through the snapshot can
        never mix content from two releases.
        """
        self._check_open()
        last_race: Exception | None = None
        for _attempt in range(4):
            state = self._read_state()
            selected = version if version is not None else state.get("current")
            if selected is None:
                raise NoReleaseError("no version has been published")
            if not _VERSION_RE.match(selected):
                raise UnknownVersionError(f"invalid version id: {selected!r}")

            lock_fd = os.open(
                str(self._version_lock_path(selected)),
                os.O_RDWR | os.O_CREAT,
                0o644,
            )
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_SH)
                dir_fd = os.open(
                    str(self._version_dir(selected)),
                    os.O_RDONLY | os.O_DIRECTORY,
                )
            except FileNotFoundError as exc:
                last_race = exc
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)
                if version is not None:
                    raise UnknownVersionError(f"unknown version: {selected}") from exc
                continue
            except BaseException:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)
                raise

            record = self._record_for(state, selected)
            # The manifest check is inside the pin, so reclamation cannot
            # remove the manifest between this check and the returned pin.
            if not self._manifest_path(selected).is_file():
                os.close(dir_fd)
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                finally:
                    os.close(lock_fd)
                if version is not None:
                    raise IntegrityError(f"version is incomplete: {selected}")
                last_race = IntegrityError(f"version is incomplete: {selected}")
                continue
            return Snapshot(
                selected,
                str(self._version_dir(selected)),
                dir_fd,
                lock_fd,
                tree_digest=(record or {}).get("tree_digest", ""),
                total_bytes=(record or {}).get("total_bytes", 0),
                file_count=(record or {}).get("file_count", 0),
            )
        raise IntegrityError(
            f"current version kept changing during snapshot: {last_race}"
        )

    def read(self, path: str) -> bytes:
        """Read one file from the current version using a fresh snapshot."""
        with self.snapshot() as snap:
            return snap.read(path)

    # ------------------------------------------------------------------
    # reclamation
    # ------------------------------------------------------------------

    def _request_gc(self) -> None:
        self._gc_event.set()

    def _gc_loop(self) -> None:
        while not self._stop_event.is_set():
            self._gc_event.wait(self.gc_interval)
            self._gc_event.clear()
            if self._stop_event.is_set():
                break
            try:
                self.gc()
            except (ReleaseError, OSError, ManagerClosedError):
                pass

    def gc(self, *, force: bool = False) -> GCStats:
        """Remove versions outside the retention window and orphan blobs."""
        self._check_open()
        with self._write_lock(timeout=self.lock_timeout, recover=False):
            return self._gc_locked(force=force)

    def _gc_locked(self, *, force: bool = False) -> GCStats:
        state = self._read_state()
        stats = GCStats()
        releases = sorted(state["releases"], key=lambda item: item["seq"])
        pinned_versions = {
            version for version in (state.get("current"), state.get("previous"))
            if version is not None
        }
        keep_versions = set(pinned_versions)
        for record in reversed(releases):
            if len(keep_versions) >= self.retain_versions:
                break
            keep_versions.add(record["version"])

        for entry in os.scandir(self.root / "versions"):
            if entry.name in keep_versions or not entry.is_dir(follow_symlinks=False):
                continue
            lock_fd = os.open(
                str(self._version_lock_path(entry.name)),
                os.O_RDWR | os.O_CREAT,
                0o644,
            )
            try:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    stats.skipped_pinned += 1
                    # A reader still owns this tree, so its manifest and
                    # blobs must survive this pass as well.
                    keep_versions.add(entry.name)
                    continue
                size = self._tree_logical_bytes(entry.path)
                remove_tree(entry.path)
                stats.removed_versions += 1
                stats.freed_bytes += size
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                os.close(lock_fd)

        kept_manifests: dict[str, list[list[Any]]] = {}
        for version in keep_versions:
            if not self._version_complete(version):
                continue
            try:
                manifest = decode_manifest(
                    self._manifest_path(version).read_bytes()
                )
                kept_manifests[version] = manifest["entries"]
            except (OSError, ValueError, KeyError, IntegrityError):
                continue

        for path in os.scandir(self.root / "manifests"):
            if not path.is_file():
                continue
            version = path.name.removesuffix(".json.gz")
            if version in keep_versions:
                continue
            try:
                size = path.stat().st_size
                os.unlink(path.path)
                stats.removed_manifests += 1
                stats.freed_bytes += size
            except FileNotFoundError:
                continue

        # Without every retained manifest we cannot know which blobs are live;
        # deleting none is safer than deleting something still reachable.
        if len(kept_manifests) == len(keep_versions):
            live_blobs: set[str] = set()
            for entries in kept_manifests.values():
                live_blobs.update(referenced_blobs(entries))
            for entry in os.scandir(self.root / "blobs"):
                if not entry.is_file() or entry.name in live_blobs:
                    continue
                try:
                    size = entry.stat().st_blocks * 512
                    os.unlink(entry.path)
                    stats.removed_blobs += 1
                    stats.freed_bytes += size
                except FileNotFoundError:
                    continue
        return stats

    @staticmethod
    def _tree_logical_bytes(root: str) -> int:
        total = 0
        for current, _, files in os.walk(root):
            for name in files:
                try:
                    total += os.lstat(os.path.join(current, name)).st_size
                except FileNotFoundError:
                    pass
        return total

    # ------------------------------------------------------------------
    # rollback
    # ------------------------------------------------------------------

    def rollback(
        self,
        version: str | None = None,
        *,
        verify: bool = True,
        timeout: float = 2.0,
        _failpoint: str | None = None,
    ) -> ReleaseInfo:
        """Atomically return to a retained or reconstructable version.

        Preparation (which may rebuild an evicted tree from its manifest and
        blobs) happens while the old current version stays visible.  Readers
        therefore continue to be served during the entire rollback; only the
        final pointer replacement is a critical section.
        """
        self._check_open()
        self._failpoint = _failpoint
        staging: str | None = None
        try:
            with self._write_lock():
                started = time.perf_counter()
                state = self._read_state()
                target = version if version is not None else state.get("previous")
                if target is None:
                    raise RollbackError("there is no previous version to roll back to")
                if not _VERSION_RE.match(target):
                    raise UnknownVersionError(f"invalid version id: {target!r}")
                record = self._record_for(state, target)
                if record is None:
                    raise UnknownVersionError(f"version is not in history: {target}")
                if target == state.get("current"):
                    return ReleaseInfo.from_record(record, available=True)

                if verify:
                    complete = self._version_complete(target, verify_files=True)
                else:
                    complete = self._version_complete(target)
                if not complete:
                    staging = self._rebuild_version(target, timeout=timeout)
                self._check_failpoint("before_swap")
                if staging is not None:
                    self._install_rebuilt(target, staging, timeout=timeout)
                    staging = None
                if verify and not self._version_complete(
                    target, verify_files=True
                ):
                    raise RollbackError(
                        f"cannot verify reconstructed version: {target}"
                    )

                old_current = state.get("current")
                state["previous"] = old_current
                state["current"] = target
                switch_seconds = self._commit_state(state, target)
                prepare_seconds = (
                    time.perf_counter() - started - switch_seconds
                )
                self.last_prepare_seconds = prepare_seconds
                self._request_gc()
                return ReleaseInfo.from_record(
                    record,
                    switch_seconds=switch_seconds,
                    prepare_seconds=prepare_seconds,
                    available=True,
                )
        finally:
            self._failpoint = None
            if staging is not None:
                remove_tree(staging)

    def _rebuild_version(self, version: str, *, timeout: float) -> str:
        manifest_path = self._manifest_path(version)
        if not manifest_path.is_file():
            raise UnknownVersionError(f"manifest missing for {version}")
        try:
            manifest = decode_manifest(manifest_path.read_bytes())
            entries = manifest["entries"]
        except (OSError, ValueError, KeyError, IntegrityError) as exc:
            raise RollbackError(f"cannot read manifest for {version}: {exc}") from exc

        staging = temp_name(str(self.root / "staging"), f"rollback-{version}")
        os.mkdir(staging)
        try:
            for entry in entries:
                kind, rel = entry[0], entry[1]
                dst = os.path.join(staging, rel)
                if kind == "d":
                    os.mkdir(dst)
                elif kind == "f":
                    blob = str(self.root / "blobs" / entry[2])
                    if not os.path.isfile(blob):
                        raise RollbackError(f"blob missing for {rel}")
                    copy_or_link(blob, dst)
                elif kind == "l":
                    os.symlink(entry[2], dst)
                else:
                    raise RollbackError(f"unknown manifest entry: {kind}")
            digest = compute_tree_digest(entries)
            if digest != manifest.get("tree_digest"):
                raise IntegrityError("manifest digest does not match its entries")
            if self.sync:
                self._fsync_tree(staging)
            self._verify_tree(staging, entries)
            return staging
        except BaseException:
            remove_tree(staging)
            raise

    def _install_rebuilt(
        self, version: str, staging: str, *, timeout: float
    ) -> None:
        """Replace an incomplete version directory after readers drain."""
        target = str(self._version_dir(version))
        if os.path.isdir(target):
            lock_fd = os.open(
                str(self._version_lock_path(version)),
                os.O_RDWR | os.O_CREAT,
                0o644,
            )
            deadline = time.monotonic() + max(0.0, timeout)
            try:
                while True:
                    try:
                        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise RollbackError(
                                f"readers are still using {version}"
                            )
                        time.sleep(0.005)
                remove_tree(target)
            finally:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
                os.close(lock_fd)
        os.rename(staging, target)
        fsync_dir(str(self.root / "versions"))

    # ------------------------------------------------------------------
    # accounting and lifecycle
    # ------------------------------------------------------------------

    def disk_stats(self) -> DiskStats:
        """Physical disk usage, de-duplicating hard links by inode."""
        from .fsutil import allocated_bytes

        self._check_open()
        state = self._read_state()
        current = state.get("current")
        total = allocated_bytes(str(self.root))
        if current is None:
            return DiskStats(total_allocated=total)
        current_dir = str(self._version_dir(current))
        current_allocated = allocated_bytes(current_dir)
        record = self._record_for(state, current) or {}
        logical = int(record.get("total_bytes", 0))
        extra = max(0, total - current_allocated)
        ratio = (extra / logical) if logical else 0.0
        return DiskStats(
            total_allocated=total,
            current_allocated=current_allocated,
            extra_bytes=extra,
            current_logical_bytes=logical,
            extra_ratio=ratio,
        )

    def close(self) -> None:
        if self._closed:
            return
        self._stop_event.set()
        self._gc_event.set()
        if self._gc_thread is not None:
            self._gc_thread.join(timeout=2.0)
        self._closed = True

    def __enter__(self) -> "ReleaseManager":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
