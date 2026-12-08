"""Immutable-generation object store with streaming, pinned reads.

Commit protocol (a key's writes are serialized):

    stream body -> tmp/<uuid>.part
    fsync(data) -> rename to objects/<keyhash>/<gen>.<sha16>.data
    fsync(object dir)
    write <gen>.meta.json atomically -> fsync(object dir)
    publish generation in memory -> return success

The metadata file appears only after both the data bytes and their chunk
checksums are durable. Recovery chooses the highest generation whose
metadata is complete and whose data file is present at the recorded size.
A crash can therefore leave orphan temp/data files, but it cannot make a
successfully acknowledged generation disappear or expose a half-written
one.

Readers pin one immutable generation under the store lock, then open and
stream that file in fixed-size chunks. A writer never rewrites a data
file; it creates a new generation. Garbage collection unlinks old files
only after the pin count is zero and a grace period has elapsed.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Iterator, Optional

from .disk import Disk
from .errors import (
    IntegrityError,
    InvalidKey,
    NotFoundError,
    ObjectSizeMismatch,
    ObjectTooLarge,
)

DEFAULT_CHUNK_SIZE = 256 * 1024
DEFAULT_MAX_OBJECT_BYTES = 8 * 1024 * 1024 * 1024
MAX_KEY_BYTES = 1024


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _key_hash(key: str) -> str:
    return _sha256_hex(key.encode("utf-8"))


def _chunk_count(size: int, chunk_size: int) -> int:
    return (size + chunk_size - 1) // chunk_size


@dataclass(frozen=True)
class Generation:
    """One immutable committed version of an object."""

    key: str
    generation: int
    data_name: str
    size: int
    sha256: str
    chunks: tuple[str, ...]
    chunk_size: int
    created: float

    @property
    def etag(self) -> str:
        return self.sha256

    def as_dict(self) -> dict:
        return {
            "key": self.key,
            "generation": self.generation,
            "data_name": self.data_name,
            "size": self.size,
            "sha256": self.sha256,
            "chunks": list(self.chunks),
            "chunk_size": self.chunk_size,
            "created": self.created,
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "Generation":
        return cls(
            key=str(raw["key"]),
            generation=int(raw["generation"]),
            data_name=str(raw["data_name"]),
            size=int(raw["size"]),
            sha256=str(raw["sha256"]),
            chunks=tuple(str(item) for item in raw["chunks"]),
            chunk_size=int(raw["chunk_size"]),
            created=float(raw["created"]),
        )


class _Live:
    """A generation plus its in-process read pin count."""

    __slots__ = ("info", "dir", "pins", "retired_at")

    def __init__(self, info: Generation, dir_path: Path) -> None:
        self.info = info
        self.dir = dir_path
        self.pins = 0
        self.retired_at: Optional[float] = None

    @property
    def data_path(self) -> Path:
        return self.dir / self.info.data_name

    @property
    def meta_path(self) -> Path:
        return self.dir / f"{self.info.generation}.meta.json"


class _KeyState:
    __slots__ = (
        "versions",
        "current",
        "write_lock",
        "tombstone",
        "next_generation",
    )

    def __init__(self) -> None:
        self.versions: dict[int, _Live] = {}
        self.current: Optional[_Live] = None
        self.write_lock = threading.Lock()
        self.tombstone = -1
        self.next_generation = 1


class ObjectStore:
    """Durable object store whose reads are isolated from slow writers."""

    def __init__(
        self,
        data_dir: str | os.PathLike[str],
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        max_object_bytes: int = DEFAULT_MAX_OBJECT_BYTES,
        gc_grace_seconds: float = 0.25,
        disk: Optional[Disk] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if chunk_size < 4096:
            raise ValueError("chunk_size must be at least 4096 bytes")
        if max_object_bytes < 0:
            raise ValueError("max_object_bytes must be non-negative")
        if gc_grace_seconds < 0:
            raise ValueError("gc_grace_seconds must be non-negative")
        self.root = Path(data_dir)
        self.chunk_size = chunk_size
        self.max_object_bytes = max_object_bytes
        self.gc_grace_seconds = gc_grace_seconds
        self.disk = disk or Disk()
        self._clock = clock
        self._lock = threading.RLock()
        self._keys: dict[str, _KeyState] = {}
        self._objects_dir = self.root / "objects"
        self._tmp_dir = self.root / "tmp"
        self._objects_dir.mkdir(parents=True, exist_ok=True)
        self._tmp_dir.mkdir(parents=True, exist_ok=True)
        self._gc_stop = threading.Event()
        self._gc_thread: Optional[threading.Thread] = None
        self._counters = {
            "puts": 0,
            "gets": 0,
            "bytes_read": 0,
            "bytes_written": 0,
            "integrity_errors": 0,
            "recovered_objects": 0,
            "replaced_objects": 0,
        }
        self._recover()

    # ------------------------------------------------------------------
    # Recovery and metadata
    # ------------------------------------------------------------------

    def _object_dir(self, key: str) -> Path:
        return self._objects_dir / _key_hash(key)

    def _state_for(self, key: str) -> _KeyState:
        state = self._keys.get(key)
        if state is None:
            state = _KeyState()
            self._keys[key] = state
        return state

    def _valid_generation(self, live: _Live) -> bool:
        try:
            stat = live.data_path.stat()
        except OSError:
            return False
        if stat.st_size != live.info.size:
            return False
        expected = _chunk_count(live.info.size, live.info.chunk_size)
        return len(live.info.chunks) == expected

    def _read_meta(self, path: Path) -> Optional[Generation]:
        try:
            with open(path, "r", encoding="utf-8") as file:
                raw = json.load(file)
            return Generation.from_dict(raw)
        except (OSError, ValueError, KeyError, TypeError):
            return None

    def _recover(self) -> None:
        recovered = 0
        for object_dir in sorted(self._objects_dir.iterdir()):
            if not object_dir.is_dir():
                continue
            tombstone, tomb_key = self._read_tombstone(object_dir)
            key = tomb_key
            for meta_path in object_dir.glob("*.meta.json"):
                info = self._read_meta(meta_path)
                if info is None:
                    continue
                key = info.key
                if _key_hash(info.key) != object_dir.name:
                    continue
                state = self._state_for(info.key)
                state.next_generation = max(
                    state.next_generation, info.generation + 1
                )
                if info.generation > tombstone:
                    state.tombstone = tombstone
                if info.generation <= tombstone:
                    continue
                live = _Live(info, object_dir)
                if not self._valid_generation(live):
                    continue
                state.versions[info.generation] = live
                if (
                    state.current is None
                    or info.generation > state.current.info.generation
                ):
                    state.current = live
                recovered += 1
            if key is not None:
                state = self._state_for(key)
                state.tombstone = tombstone
                state.next_generation = max(state.next_generation, tombstone + 1)
        self._counters["recovered_objects"] = recovered
        self._clean_tmp()

    def _read_tombstone(self, object_dir: Path) -> tuple[int, Optional[str]]:
        path = object_dir / "TOMBSTONE"
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            return int(raw["generation"]), str(raw["key"])
        except (OSError, ValueError, KeyError, TypeError):
            return -1, None

    def _clean_tmp(self) -> None:
        for path in self._tmp_dir.glob("*.part"):
            try:
                path.unlink()
            except OSError:
                pass

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    @staticmethod
    def validate_key(key: str) -> str:
        if not isinstance(key, str) or not key:
            raise InvalidKey("key must be a non-empty string")
        encoded = key.encode("utf-8")
        if len(encoded) > MAX_KEY_BYTES:
            raise InvalidKey("key exceeds the 1024-byte limit")
        if any(ord(char) < 0x20 for char in key):
            raise InvalidKey("key contains control characters")
        return key

    def _next_generation(self, state: _KeyState) -> int:
        with self._lock:
            generation = max(
                state.next_generation,
                state.tombstone + 1,
                (max(state.versions) + 1) if state.versions else 1,
            )
            state.next_generation = generation + 1
            return generation

    def _write_meta_atomic(self, meta: Generation, object_dir: Path) -> None:
        payload = json.dumps(meta.as_dict(), separators=(",", ":")).encode("utf-8")
        temp = object_dir / f".{meta.generation}.meta.tmp-{uuid.uuid4().hex}"
        try:
            with self.disk.open_write(temp) as file:
                self.disk.write(file, payload)
                self.disk.fsync(file)
            self.disk.rename(temp, object_dir / f"{meta.generation}.meta.json")
            self.disk.fsync_dir(object_dir)
        except BaseException:
            self.disk.unlink(temp)
            raise

    def put(self, key: str, data: bytes) -> Generation:
        """Store ``data`` as a new immutable generation."""

        return self.put_stream(key, (data,), length=len(data))

    def put_stream(
        self,
        key: str,
        chunks: Iterable[bytes],
        *,
        length: Optional[int] = None,
    ) -> Generation:
        """Stream bytes into a new generation without buffering the object.

        ``length`` is the expected byte count (HTTP ``Content-Length``).
        At most ``chunk_size`` bytes are held in memory at any moment.
        """

        self.validate_key(key)
        if length is not None:
            if length < 0:
                raise ObjectSizeMismatch("negative Content-Length")
            if length > self.max_object_bytes:
                raise ObjectTooLarge(
                    f"object size {length} exceeds limit {self.max_object_bytes}"
                )
        state = self._state_for(key)
        with state.write_lock:
            generation = self._next_generation(state)
            object_dir = self._object_dir(key)
            if not object_dir.exists():
                object_dir.mkdir(parents=True, exist_ok=True)
                self.disk.fsync_dir(self._objects_dir)
            temp = self._tmp_dir / f"{uuid.uuid4().hex}.part"
            spool = _ChunkSpool(self, temp)
            final_path: Optional[Path] = None
            published = False
            try:
                with self.disk.open_write(temp) as file:
                    spool.file = file
                    for piece in chunks:
                        if not isinstance(piece, (bytes, bytearray)):
                            piece = bytes(piece)
                        spool.feed(piece)
                    spool.flush()
                    self.disk.fsync(file)
                if length is not None and spool.total != length:
                    raise ObjectSizeMismatch(
                        f"received {spool.total} bytes, expected {length}"
                    )
                self.disk.fsync_dir(object_dir)
                data_name = (
                    f"{generation}.{spool.full_sha[:16]}.data"
                )
                final_path = object_dir / data_name
                self.disk.rename(temp, final_path)
                self.disk.fsync_dir(object_dir)
                info = Generation(
                    key=key,
                    generation=generation,
                    data_name=data_name,
                    size=spool.total,
                    sha256=spool.full_sha,
                    chunks=tuple(spool.chunk_hashes),
                    chunk_size=self.chunk_size,
                    created=self._clock(),
                )
                self._write_meta_atomic(info, object_dir)
                live = _Live(info, object_dir)
                with self._lock:
                    state.versions[generation] = live
                    previous = state.current
                    state.current = live
                    state.tombstone = -1
                    if previous is not None:
                        self._counters["replaced_objects"] += 1
                    self._counters["puts"] += 1
                    self._counters["bytes_written"] += spool.total
                published = True
                return info
            finally:
                spool.close()
                self.disk.unlink(temp)
                if final_path is not None and not published:
                    self.disk.unlink(final_path)


    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def _pin(self, live: _Live) -> None:
        live.pins += 1
        live.retired_at = None

    def _unpin(self, live: _Live) -> None:
        if live.pins > 0:
            live.pins -= 1
        if live.pins == 0:
            live.retired_at = self._clock()

    def _candidates_locked(self, state: _KeyState) -> list[_Live]:
        candidates = [
            live
            for generation, live in state.versions.items()
            if generation > state.tombstone
        ]
        candidates.sort(key=lambda live: live.info.generation, reverse=True)
        return candidates

    def open_reader(self, key: str, *, prefetch_first: bool = True) -> "ReadHandle":
        """Pin the newest readable generation and open a private handle.

        If a generation vanished or was truncated behind our back, try the
        next older committed generation rather than return an empty body.
        """

        self.validate_key(key)
        with self._lock:
            state = self._keys.get(key)
            if state is None:
                raise NotFoundError(key)
            candidates = self._candidates_locked(state)
            if not candidates:
                raise NotFoundError(key)
            for live in candidates:
                self._pin(live)
        chosen = None
        file = None
        prefetched: Optional[bytes] = None
        saw_integrity_failure = False
        try:
            for live in candidates:
                try:
                    file = self.disk.open_read(live.data_path)
                    if os.fstat(file.fileno()).st_size != live.info.size:
                        file.close()
                        file = None
                        saw_integrity_failure = True
                        continue
                    if prefetch_first:
                        if live.info.size == 0:
                            if live.info.sha256 != _sha256_hex(b""):
                                saw_integrity_failure = True
                                file.close()
                                file = None
                                continue
                            prefetched = b""
                        else:
                            length = min(live.info.chunk_size, live.info.size)
                            first = self.disk.read_exact(file, length)
                            if (
                                len(first) != length
                                or _sha256_hex(first) != live.info.chunks[0]
                            ):
                                saw_integrity_failure = True
                                file.close()
                                file = None
                                continue
                            prefetched = first
                    chosen = live
                    break
                except OSError:
                    saw_integrity_failure = True
                    if file is not None:
                        try:
                            file.close()
                        except OSError:
                            pass
                        file = None
                    continue
        finally:
            with self._lock:
                for live in candidates:
                    if live is not chosen:
                        self._unpin(live)
        if chosen is None or file is None:
            if saw_integrity_failure:
                self._counters["integrity_errors"] += 1
                raise IntegrityError(
                    f"no readable generation for {key!r}"
                )
            raise NotFoundError(key)
        self._counters["gets"] += 1
        return ReadHandle(self, chosen, file, prefetched)

    def stat(self, key: str) -> Generation:
        self.validate_key(key)
        with self._lock:
            state = self._keys.get(key)
            if state is None or state.current is None:
                raise NotFoundError(key)
            if state.current.info.generation <= state.tombstone:
                raise NotFoundError(key)
            return state.current.info

    def exists(self, key: str) -> bool:
        try:
            self.stat(key)
        except NotFoundError:
            return False
        return True

    def read(self, key: str) -> bytes:
        """Read an object into memory (for small objects and tests)."""

        with self.open_reader(key) as reader:
            return b"".join(reader.iter_chunks())

    def get(self, key: str) -> bytes:
        return self.read(key)

    # ------------------------------------------------------------------
    # Deletes and stale-version reclamation
    # ------------------------------------------------------------------

    def _write_tombstone_atomic(
        self, key: str, generation: int, object_dir: Path
    ) -> None:
        payload = json.dumps(
            {"key": key, "generation": generation}, separators=(",", ":")
        ).encode("utf-8")
        temp = object_dir / f".tombstone.tmp-{uuid.uuid4().hex}"
        try:
            with self.disk.open_write(temp) as file:
                self.disk.write(file, payload)
                self.disk.fsync(file)
            self.disk.rename(temp, object_dir / "TOMBSTONE")
            self.disk.fsync_dir(object_dir)
        except BaseException:
            self.disk.unlink(temp)
            raise

    def delete(self, key: str) -> bool:
        """Persist a tombstone. Pinned generations stay readable."""

        self.validate_key(key)
        state = self._state_for(key)
        with state.write_lock:
            with self._lock:
                if state.current is None or state.current.info.generation <= state.tombstone:
                    return False
            generation = self._next_generation(state)
            object_dir = self._object_dir(key)
            if not object_dir.exists():
                object_dir.mkdir(parents=True, exist_ok=True)
                self.disk.fsync_dir(self._objects_dir)
            self._write_tombstone_atomic(key, generation, object_dir)
            with self._lock:
                state.tombstone = max(state.tombstone, generation)
                state.current = None
                state.next_generation = max(state.next_generation, generation + 1)
            return True

    def gc(self) -> int:
        """Unlink old generations that are unpinned and past the grace period."""

        now = self._clock()
        victims: list[_Live] = []
        with self._lock:
            for state in self._keys.values():
                for generation, live in list(state.versions.items()):
                    if live is state.current:
                        continue
                    if live.pins:
                        continue
                    age_from = live.retired_at
                    if age_from is None:
                        age_from = live.info.created
                    if now - age_from < self.gc_grace_seconds:
                        continue
                    del state.versions[generation]
                    victims.append(live)
        count = 0
        for live in victims:
            self.disk.unlink(live.data_path)
            self.disk.unlink(live.meta_path)
            count += 1
        count += self._sweep_orphans(now)
        return count

    def _sweep_orphans(self, now: float) -> int:
        count = 0
        with self._lock:
            protected = {
                live.meta_path
                for state in self._keys.values()
                for live in state.versions.values()
                if live.pins
            }
        for object_dir in self._objects_dir.iterdir():
            if not object_dir.is_dir():
                continue
            tombstone, _ = self._read_tombstone(object_dir)
            live_meta = {
                path.name.split(".", 1)[0]
                for path in object_dir.glob("*.meta.json")
            }
            for meta_path in list(object_dir.glob("*.meta.json")):
                try:
                    generation = int(meta_path.name.split(".", 1)[0])
                except ValueError:
                    continue
                if generation > tombstone:
                    continue
                if meta_path in protected:
                    continue
                try:
                    if now - meta_path.stat().st_mtime < self.gc_grace_seconds:
                        continue
                    meta_path.unlink()
                    live_meta.discard(str(generation))
                    for data_path in object_dir.glob(f"{generation}.*.data"):
                        data_path.unlink()
                        count += 1
                    count += 1
                except OSError:
                    continue
            for path in object_dir.iterdir():
                is_temp = path.name.startswith(".") and ".tmp-" in path.name
                is_data_orphan = (
                    path.suffix == ".data"
                    and path.name.split(".", 1)[0] not in live_meta
                )
                if not is_temp and not is_data_orphan:
                    continue
                try:
                    if now - path.stat().st_mtime < self.gc_grace_seconds:
                        continue
                    path.unlink()
                    count += 1
                except OSError:
                    continue
        return count

    def start_gc(self, interval: float = 1.0) -> None:
        if self._gc_thread is not None and self._gc_thread.is_alive():
            return
        if interval <= 0:
            raise ValueError("interval must be positive")
        self._gc_stop.clear()

        def loop() -> None:
            while not self._gc_stop.wait(interval):
                try:
                    self.gc()
                except Exception:
                    pass

        self._gc_thread = threading.Thread(
            target=loop, name="object-store-gc", daemon=True
        )
        self._gc_thread.start()

    def close(self) -> None:
        self._gc_stop.set()
        thread = self._gc_thread
        if thread is not None:
            thread.join(timeout=2.0)
        self._gc_thread = None

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    def stats(self) -> dict:
        with self._lock:
            versions = sum(len(state.versions) for state in self._keys.values())
            pins = sum(
                live.pins
                for state in self._keys.values()
                for live in state.versions.values()
            )
            objects = sum(
                1
                for state in self._keys.values()
                if state.current is not None
                and state.current.info.generation > state.tombstone
            )
            counters = dict(self._counters)
        counters.update(
            {
                "objects": objects,
                "versions": versions,
                "pins": pins,
                "chunk_size": self.chunk_size,
            }
        )
        return counters


class ReadHandle:
    """A pinned, immutable generation streamed in checksummed chunks."""

    __slots__ = (
        "_store",
        "_live",
        "_file",
        "_closed",
        "_started",
        "_prefetched",
    )

    def __init__(
        self,
        store: ObjectStore,
        live: _Live,
        file,
        prefetched: Optional[bytes] = None,
    ) -> None:
        self._store = store
        self._live = live
        self._file = file
        self._closed = False
        self._started = False
        self._prefetched = prefetched

    @property
    def generation(self) -> Generation:
        return self._live.info

    @property
    def size(self) -> int:
        return self._live.info.size

    @property
    def sha256(self) -> str:
        return self._live.info.sha256

    def iter_chunks(self) -> Iterator[bytes]:
        if self._started:
            raise RuntimeError("a ReadHandle can only be streamed once")
        self._started = True
        info = self._live.info
        remaining = info.size
        index = 0
        try:
            if self._prefetched:
                remaining -= len(self._prefetched)
                index = 1
                self._store._counters["bytes_read"] += len(self._prefetched)
                yield self._prefetched
            while remaining > 0:
                length = min(info.chunk_size, remaining)
                payload = self._store.disk.read_exact(self._file, length)
                if len(payload) != length:
                    self._store._counters["integrity_errors"] += 1
                    raise IntegrityError(
                        f"short read at chunk {index}: "
                        f"{len(payload)}/{length} bytes"
                    )
                if _sha256_hex(payload) != info.chunks[index]:
                    self._store._counters["integrity_errors"] += 1
                    raise IntegrityError(
                        f"checksum mismatch at chunk {index}"
                    )
                self._store._counters["bytes_read"] += length
                remaining -= length
                index += 1
                yield payload
        finally:
            self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._file.close()
        finally:
            with self._store._lock:
                self._store._unpin(self._live)

    def __iter__(self) -> Iterator[bytes]:
        return self.iter_chunks()

    def __enter__(self) -> "ReadHandle":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class _ChunkSpool:
    """Bounded writer that hashes both the whole object and fixed chunks."""

    __slots__ = (
        "store",
        "temp",
        "file",
        "_buffer",
        "chunk_hashes",
        "total",
        "_whole",
        "_failed",
    )

    def __init__(self, store: ObjectStore, temp: Path) -> None:
        self.store = store
        self.temp = temp
        self.file = None
        self._buffer = bytearray()
        self.chunk_hashes: list[str] = []
        self.total = 0
        self._whole = hashlib.sha256()
        self._failed = False

    def feed(self, piece: bytes) -> None:
        if self._failed:
            return
        if self.total + len(piece) > self.store.max_object_bytes:
            self._failed = True
            raise ObjectTooLarge(
                f"object exceeds limit {self.store.max_object_bytes}"
            )
        self.total += len(piece)
        self._whole.update(piece)
        view = memoryview(piece)
        offset = 0
        while offset < len(view):
            room = self.store.chunk_size - len(self._buffer)
            take = min(room, len(view) - offset)
            self._buffer.extend(view[offset : offset + take])
            offset += take
            if len(self._buffer) == self.store.chunk_size:
                self._emit()

    def _emit(self) -> None:
        if not self._buffer:
            return
        payload = bytes(self._buffer)
        self._buffer.clear()
        self.chunk_hashes.append(_sha256_hex(payload))
        written = self.store.disk.write(self.file, payload)
        if written != len(payload):
            raise OSError("short write while spooling object")

    def flush(self) -> None:
        self._emit()

    @property
    def full_sha(self) -> str:
        return self._whole.hexdigest()

    def close(self) -> None:
        self.file = None
        self._buffer.clear()
