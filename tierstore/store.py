"""A hot/cold tiered object store with atomic, pin-safe migration."""

from __future__ import annotations

import hashlib
import os
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from .budget import DiskBudget, ExtraReplicaBudget
from .errors import (
    DiskBudgetExceeded,
    IntegrityError,
    MigrationDeferred,
    NotFoundError,
    TierStoreError,
    VersionConflict,
)
from .model import (
    ObjectRef,
    Record,
    VALID_TIERS,
    file_id_for,
    key_token,
    safe_relative_path,
)
from .stats import ConsistencyReport, MigrationReport, StoreStats
from .throttle import MigrationGovernor


@dataclass
class _ExtraLease:
    source_file_id: str
    size: int
    released: bool = False


class TieredStore:
    """Immutable objects, one visible reference per key, atomic tier moves."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        disk_budget_bytes: int,
        extra_replica_ratio: float = 0.20,
        migration_rate_bytes_per_sec: float | None = 64 * 1024 * 1024,
        max_migration_slowdown: float = 1.25,
        hot_tail_target_ms: float = 50.0,
        chunk_bytes: int = 64 * 1024,
        fsync: bool = True,
        read_retry_budget: float = 0.100,
        deep_read_verify: bool = False,
    ) -> None:
        self.root = Path(root)
        self.hot_dir = self.root / "hot"
        self.cold_dir = self.root / "cold"
        self.staging_dir = self.root / "staging"
        self.meta_dir = self.root / "meta"
        self._fsync = bool(fsync)
        self._chunk_bytes = max(4096, int(chunk_bytes))
        self._read_retry_budget = max(0.0, float(read_retry_budget))
        self._deep_read_verify = bool(deep_read_verify)

        for path in (self.root, self.hot_dir, self.cold_dir, self.staging_dir, self.meta_dir):
            path.mkdir(parents=True, exist_ok=True)

        self._index: dict[str, Record] = {}
        self._load_metadata()
        self._remove_unreferenced_files()

        self._disk = DiskBudget(disk_budget_bytes)
        self._disk.scan(self.root)
        self._extra = ExtraReplicaBudget(extra_replica_ratio)
        self.governor = MigrationGovernor(
            migration_rate_bytes_per_sec,
            max_slowdown=max_migration_slowdown,
            target_p99_ms=hot_tail_target_ms,
        )

        self._meta_lock = threading.RLock()
        self._stats_lock = threading.Lock()
        self._migration_gate = threading.Lock()
        self._key_locks: dict[str, threading.RLock] = {}
        self._pins: dict[str, int] = {}
        self._orphan_refs: dict[str, object] = {}
        self._extra_leases: dict[str, list[_ExtraLease]] = {}

        self._reads = 0
        self._read_errors = 0
        self._read_retries = 0
        self._migrations = 0
        self._migration_bytes = 0
        self._migration_deferred = 0

    # ------------------------------------------------------------------ init
    def _load_metadata(self) -> None:
        for meta_path in sorted(self.meta_dir.glob("*.json")):
            try:
                raw = meta_path.read_bytes()
                record = Record.from_json_bytes(raw)
                safe_relative_path(self.root, record.ref.path)
            except (OSError, ValueError, KeyError, TypeError) as exc:
                raise IntegrityError(
                    f"invalid metadata file {meta_path.name}"
                ) from exc
            if meta_path.stem != key_token(record.key):
                raise IntegrityError(
                    f"metadata filename does not match key: {meta_path.name}"
                )
            self._index[record.key] = record

    def _remove_unreferenced_files(self) -> None:
        referenced = {str(safe_relative_path(self.root, rec.ref.path)) for rec in self._index.values()}
        for path in self.staging_dir.glob("*"):
            try:
                path.unlink()
            except OSError:
                pass
        for meta_path in self.meta_dir.glob(".tmp-*"):
            try:
                meta_path.unlink()
            except OSError:
                pass
        for tier_dir in (self.hot_dir, self.cold_dir):
            for path in tier_dir.rglob("*"):
                if not path.is_file():
                    continue
                if str(path) not in referenced:
                    try:
                        path.unlink()
                    except OSError:
                        pass

    def _key_lock(self, key: str) -> threading.RLock:
        with self._meta_lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.RLock()
                self._key_locks[key] = lock
            return lock

    def _meta_path(self, key: str) -> Path:
        return self.meta_dir / f"{key_token(key)}.json"

    def _object_relative_path(self, tier: str, key: str, file_id: str) -> str:
        return f"{tier}/{key_token(key)}/{file_id}.obj"

    def _write_bytes(self, path: Path, payload: bytes) -> None:
        with open(path, "wb") as handle:
            handle.write(payload)
            handle.flush()
            if self._fsync:
                os.fsync(handle.fileno())

    def _sync_dir(self, path: Path) -> None:
        if not self._fsync:
            return
        try:
            descriptor = os.open(path, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        except OSError:
            pass

    def _persist_record(self, record: Record) -> None:
        payload = record.to_json_bytes()
        meta_path = self._meta_path(record.key)
        temp_path = self.meta_dir / f".tmp-{uuid.uuid4().hex}"
        size = len(payload)
        self._disk.reserve(size)
        reservation_open = True
        temp_tracked = False
        try:
            self._write_bytes(temp_path, payload)
            self._disk.commit_reserved(temp_path, size)
            reservation_open = False
            temp_tracked = True
            os.replace(temp_path, meta_path)
            temp_tracked = False
            self._disk.replace(temp_path, meta_path)
            self._sync_dir(self.meta_dir)
        except BaseException:
            if temp_path.exists():
                if temp_tracked:
                    self._disk.untrack(temp_path)
                try:
                    temp_path.unlink()
                except OSError:
                    pass
            if reservation_open:
                self._disk.release(size)
            raise

    def _remove_record_file(self, record: Record) -> None:
        meta_path = self._meta_path(record.key)
        try:
            meta_path.unlink()
            self._disk.untrack(meta_path)
        except FileNotFoundError:
            pass
        self._sync_dir(self.meta_dir)

    # --------------------------------------------------------------- staging
    def _stage_object(
        self,
        key: str,
        tier: str,
        version: int,
        payload: bytes,
    ) -> Record:
        digest = hashlib.sha256(payload).hexdigest()
        file_id = file_id_for(version)
        staging_path = self.staging_dir / f"{file_id}.part"
        relative = self._object_relative_path(tier, key, file_id)
        final_path = safe_relative_path(self.root, relative)
        size = len(payload)
        self._disk.reserve(size)
        reservation_open = True
        staging_tracked = False
        try:
            self._write_bytes(staging_path, payload)
            self._disk.commit_reserved(staging_path, size)
            reservation_open = False
            staging_tracked = True
            final_path.parent.mkdir(parents=True, exist_ok=True)
            os.replace(staging_path, final_path)
            staging_tracked = False
            self._disk.move(staging_path, final_path)
            self._sync_dir(final_path.parent)
        except BaseException:
            if staging_path.exists():
                if staging_tracked:
                    self._disk.untrack(staging_path)
                try:
                    staging_path.unlink()
                except OSError:
                    pass
            if reservation_open:
                self._disk.release(size)
            raise
        ref = Record(
            key=key,
            ref=ObjectRef(
                tier=tier,
                path=relative,
                file_id=file_id,
                version=version,
                size=size,
                sha256=digest,
            ),
        )
        return ref

    # ---------------------------------------------------------------- writes
    def put(
        self,
        key: str,
        payload: bytes | bytearray | memoryview,
        *,
        expected_version: int | None = None,
        tier: str = "hot",
    ) -> int:
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a non-empty string")
        if tier not in VALID_TIERS:
            raise ValueError(f"unknown tier: {tier}")
        data = bytes(payload)
        with self._key_lock(key):
            with self._meta_lock:
                current = self._index.get(key)
                current_version = current.ref.version if current else 0
            if expected_version is not None and expected_version != current_version:
                raise VersionConflict(
                    f"{key}: expected version {expected_version}, "
                    f"found {current_version}"
                )
            record = self._stage_object(key, tier, current_version + 1, data)
            try:
                self._persist_record(record)
            except BaseException:
                self._discard_visible_or_orphan(record)
                raise
            retired: list = []
            with self._meta_lock:
                self._index[key] = record
                if current is not None:
                    retired.append(current.ref)
            self._retire_refs(retired)
            return record.ref.version

    # ---------------------------------------------------------------- reads
    def _pin_and_open(self, key: str) -> tuple[Record, int]:
        with self._meta_lock:
            record = self._index.get(key)
            if record is None:
                raise NotFoundError(key)
            file_id = record.ref.file_id
            self._pins[file_id] = self._pins.get(file_id, 0) + 1
            path = safe_relative_path(self.root, record.ref.path)
            try:
                descriptor = os.open(path, os.O_RDONLY)
            except BaseException:
                self._pins[file_id] -= 1
                if self._pins[file_id] <= 0:
                    self._pins.pop(file_id, None)
                raise
        return record, descriptor

    def read(self, key: str) -> bytes:
        deadline = time.perf_counter() + self._read_retry_budget
        last_error: BaseException | None = None
        attempts = 0
        while True:
            attempts += 1
            record: Record | None = None
            descriptor = -1
            started = time.perf_counter()
            try:
                record, descriptor = self._pin_and_open(key)
                stat = os.fstat(descriptor)
                if stat.st_size != record.ref.size:
                    raise IntegrityError(
                        f"{key}: size {stat.st_size} != expected {record.ref.size}"
                    )
                chunks: list[bytes] = []
                while True:
                    chunk = os.read(descriptor, self._chunk_bytes)
                    if not chunk:
                        break
                    chunks.append(chunk)
                payload = b"".join(chunks)
                if len(payload) != record.ref.size:
                    raise IntegrityError(f"{key}: short read")
                if self._deep_read_verify:
                    if hashlib.sha256(payload).hexdigest() != record.ref.sha256:
                        raise IntegrityError(f"{key}: digest mismatch")
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                with self._stats_lock:
                    self._reads += 1
                self.governor.record_latency(elapsed_ms, record.ref.tier)
                return payload
            except NotFoundError:
                raise
            except BaseException as exc:
                last_error = exc
                with self._stats_lock:
                    self._read_retries += 1
                if time.perf_counter() >= deadline:
                    with self._stats_lock:
                        self._read_errors += 1
                    if isinstance(exc, TierStoreError):
                        raise
                    raise IntegrityError(f"{key}: read failed after {attempts} attempts") from exc
                time.sleep(0)
            finally:
                if descriptor >= 0:
                    os.close(descriptor)
                if record is not None:
                    self._release_pin(record.ref.file_id)

    def read_range(self, key: str, offset: int, length: int) -> bytes:
        if offset < 0 or length < 0:
            raise ValueError("offset and length must be non-negative")
        record, descriptor = self._pin_and_open(key)
        try:
            stat = os.fstat(descriptor)
            if stat.st_size != record.ref.size:
                raise IntegrityError(f"{key}: size mismatch")
            return os.pread(descriptor, length, offset)
        finally:
            os.close(descriptor)
            self._release_pin(record.ref.file_id)

    # ------------------------------------------------------------ retirement
    def _release_pin(self, file_id: str) -> None:
        cleanup = None
        with self._meta_lock:
            count = self._pins.get(file_id, 0) - 1
            if count <= 0:
                self._pins.pop(file_id, None)
                orphan = self._orphan_refs.pop(file_id, None)
                if orphan is not None:
                    cleanup = orphan
            else:
                self._pins[file_id] = count
        if cleanup is not None:
            self._cleanup_ref(cleanup)

    def _retire_refs(self, refs: list) -> None:
        cleanup: list = []
        with self._meta_lock:
            for ref in refs:
                if self._pins.get(ref.file_id, 0) > 0:
                    self._orphan_refs[ref.file_id] = ref
                else:
                    cleanup.append(ref)
        for ref in cleanup:
            self._cleanup_ref(ref)

    def _discard_visible_or_orphan(self, record: Record) -> None:
        ref = record.ref
        with self._meta_lock:
            visible = any(r.ref.file_id == ref.file_id for r in self._index.values())
            pinned = self._pins.get(ref.file_id, 0) > 0
        if visible:
            return
        if pinned:
            with self._meta_lock:
                self._orphan_refs[ref.file_id] = ref
        else:
            self._cleanup_ref(ref)

    def _cleanup_ref(self, ref) -> None:
        path = safe_relative_path(self.root, ref.path)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            return
        try:
            self._disk.untrack(path)
        except RuntimeError:
            pass
        with self._meta_lock:
            leases = self._extra_leases.pop(ref.file_id, [])
            for lease in leases:
                if not lease.released:
                    lease.released = True
                    self._extra.release(lease.size)

    # ------------------------------------------------------------- migration
    def _snapshot_and_pin(
        self, key: str, source_tier: str, expected_version: int | None
    ) -> tuple[Record, int] | None:
        with self._meta_lock:
            record = self._index.get(key)
            if record is None:
                raise NotFoundError(key)
            if record.ref.tier != source_tier:
                return None
            if expected_version is not None and expected_version != record.ref.version:
                raise VersionConflict(
                    f"{key}: expected version {expected_version}, "
                    f"found {record.ref.version}"
                )
            file_id = record.ref.file_id
            self._pins[file_id] = self._pins.get(file_id, 0) + 1
            path = safe_relative_path(self.root, record.ref.path)
            try:
                descriptor = os.open(path, os.O_RDONLY)
            except BaseException:
                self._pins[file_id] -= 1
                if self._pins[file_id] <= 0:
                    self._pins.pop(file_id, None)
                raise
        return record, descriptor

    def _drop_tracked_file(self, path: Path) -> None:
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            return
        try:
            self._disk.untrack(path)
        except RuntimeError:
            pass

    def _copy_to_staging(
        self, key: str, source: Record, descriptor: int
    ) -> tuple[Path, _ExtraLease, str]:
        size = source.ref.size
        file_id = file_id_for(source.ref.version)
        staging_path = self.staging_dir / f"{file_id}.copy"
        dataset_bytes = self._dataset_bytes()
        if not self._extra.try_reserve(size, dataset_bytes):
            raise MigrationDeferred(
                f"{key}: copy would exceed extra replica ratio"
            )
        extra_reserved = True
        disk_reserved = False
        staging_tracked = False
        try:
            self._disk.reserve(size)
            disk_reserved = True
            digest = hashlib.sha256()
            copied = 0
            with open(staging_path, "wb") as output:
                while True:
                    chunk = os.read(descriptor, self._chunk_bytes)
                    if not chunk:
                        break
                    output.write(chunk)
                    digest.update(chunk)
                    copied += len(chunk)
                    self.governor.pace(len(chunk))
                output.flush()
                if self._fsync:
                    os.fsync(output.fileno())
            if copied != size or digest.hexdigest() != source.ref.sha256:
                raise IntegrityError(f"{key}: migrated bytes failed verification")
            self._disk.commit_reserved(staging_path, size)
            disk_reserved = False
            staging_tracked = True
            self._extra.commit(size)
            extra_reserved = False
            lease = _ExtraLease(source.ref.file_id, size)
            return staging_path, lease, file_id
        except BaseException:
            if staging_path.exists():
                if staging_tracked:
                    self._disk.untrack(staging_path)
                try:
                    staging_path.unlink()
                except OSError:
                    pass
            if disk_reserved:
                self._disk.release(size)
            if extra_reserved:
                self._extra.drop_reservation(size)
            raise

    def _commit_copy(
        self,
        key: str,
        source: Record,
        staging_path: Path,
        target_tier: str,
        lease: _ExtraLease,
        target_file_id: str,
    ) -> Record:
        relative = self._object_relative_path(target_tier, key, target_file_id)
        final_path = safe_relative_path(self.root, relative)
        with self._key_lock(key):
            with self._meta_lock:
                current = self._index.get(key)
                if current is None or current.ref.file_id != source.ref.file_id:
                    self._drop_tracked_file(staging_path)
                    self._release_lease(lease)
                    raise VersionConflict(f"{key}: source changed during migration")
            final_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.replace(staging_path, final_path)
                self._disk.move(staging_path, final_path)
                self._sync_dir(final_path.parent)
                target = Record(
                    key=key,
                    ref=ObjectRef(
                        tier=target_tier,
                        path=relative,
                        file_id=target_file_id,
                        version=source.ref.version,
                        size=source.ref.size,
                        sha256=source.ref.sha256,
                    ),
                )
                self._persist_record(target)
            except BaseException:
                self._drop_tracked_file(final_path)
                self._release_lease(lease)
                raise
            with self._meta_lock:
                self._index[key] = target
                self._extra_leases.setdefault(source.ref.file_id, []).append(lease)
            self._retire_refs([source.ref])
            return target

    def _commit_hardlink(
        self, key: str, source: Record, target_tier: str
    ) -> Record:
        file_id = file_id_for(source.ref.version)
        relative = self._object_relative_path(target_tier, key, file_id)
        final_path = safe_relative_path(self.root, relative)
        source_path = safe_relative_path(self.root, source.ref.path)
        with self._key_lock(key):
            with self._meta_lock:
                current = self._index.get(key)
                if current is None or current.ref.file_id != source.ref.file_id:
                    raise VersionConflict(f"{key}: source changed during migration")
            final_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(source_path, final_path)
                self._disk.track(final_path)
                self._sync_dir(final_path.parent)
                target = Record(
                    key=key,
                    ref=ObjectRef(
                        tier=target_tier,
                        path=relative,
                        file_id=file_id,
                        version=source.ref.version,
                        size=source.ref.size,
                        sha256=source.ref.sha256,
                    ),
                )
                self._persist_record(target)
            except OSError as exc:
                self._drop_tracked_file(final_path)
                raise MigrationDeferred(
                    f"{key}: hard-link migration unavailable: {exc}"
                ) from exc
            except BaseException:
                self._drop_tracked_file(final_path)
                raise
            with self._meta_lock:
                self._index[key] = target
            self._retire_refs([source.ref])
            return target

    def _release_lease(self, lease: _ExtraLease) -> None:
        if lease.released:
            return
        lease.released = True
        self._extra.release(lease.size)

    def migrate_one(
        self,
        key: str,
        *,
        source_tier: str = "hot",
        target_tier: str = "cold",
        expected_version: int | None = None,
    ) -> Record | None:
        if source_tier not in VALID_TIERS or target_tier not in VALID_TIERS:
            raise ValueError("unknown tier")
        if source_tier == target_tier:
            raise ValueError("source and target tiers must differ")
        with self._migration_gate:
            snapshot = self._snapshot_and_pin(key, source_tier, expected_version)
            if snapshot is None:
                return None
            source, descriptor = snapshot
            lease: _ExtraLease | None = None
            try:
                size = source.ref.size
                try:
                    staging_path, lease, target_file_id = self._copy_to_staging(
                        key, source, descriptor
                    )
                    target = self._commit_copy(
                        key,
                        source,
                        staging_path,
                        target_tier,
                        lease,
                        target_file_id,
                    )
                except (MigrationDeferred, DiskBudgetExceeded):
                    # A large object (or one arriving while a pinned old copy
                    # is still around) moves with a hard link instead.  The
                    # inode is shared, so no extra bytes are consumed.
                    try:
                        target = self._commit_hardlink(
                            key, source, target_tier
                        )
                    except DiskBudgetExceeded as exc:
                        raise MigrationDeferred(
                            f"{key}: no room to publish migration metadata"
                        ) from exc
                with self._stats_lock:
                    self._migrations += 1
                    self._migration_bytes += size
                return target
            except MigrationDeferred:
                with self._stats_lock:
                    self._migration_deferred += 1
                raise
            finally:
                os.close(descriptor)
                self._release_pin(source.ref.file_id)

    def start_background_migration(
        self,
        *,
        source_tier: str = "hot",
        target_tier: str = "cold",
        batch_size: int = 64,
        idle_sleep: float = 0.02,
    ):
        from .background import BackgroundMigrator

        return BackgroundMigrator(
            self,
            source_tier=source_tier,
            target_tier=target_tier,
            batch_size=batch_size,
            idle_sleep=idle_sleep,
        ).start()

    def _dataset_bytes(self) -> int:
        with self._meta_lock:
            return sum(record.ref.size for record in self._index.values())

    def _source_keys(self, source_tier: str) -> list[str]:
        with self._meta_lock:
            return sorted(
                key
                for key, record in self._index.items()
                if record.ref.tier == source_tier
            )

    def migrate_all(
        self,
        *,
        source_tier: str = "hot",
        target_tier: str = "cold",
        limit: int | None = None,
        max_rounds: int = 64,
    ) -> MigrationReport:
        started = time.perf_counter()
        start_errors = self.stats().read_errors
        migrated = 0
        deferred = 0
        superseded = 0
        bytes_migrated = 0
        attempts = 0
        complete = False
        for _ in range(max_rounds):
            keys = self._source_keys(source_tier)
            if not keys:
                complete = True
                break
            progress = False
            for key in keys:
                if limit is not None and attempts >= limit:
                    break
                attempts += 1
                try:
                    result = self.migrate_one(
                        key,
                        source_tier=source_tier,
                        target_tier=target_tier,
                    )
                except VersionConflict:
                    superseded += 1
                    progress = True
                except MigrationDeferred:
                    deferred += 1
                except DiskBudgetExceeded:
                    deferred += 1
                except NotFoundError:
                    progress = True
                else:
                    if result is not None:
                        migrated += 1
                        bytes_migrated += result.ref.size
                        progress = True
            if limit is not None and attempts >= limit:
                complete = not self._source_keys(source_tier)
                break
            if not progress:
                break
        else:
            complete = not self._source_keys(source_tier)
        duration = time.perf_counter() - started
        end_errors = self.stats().read_errors
        return MigrationReport(
            source_tier=source_tier,
            target_tier=target_tier,
            migrated=migrated,
            bytes_migrated=bytes_migrated,
            deferred=deferred,
            superseded=superseded,
            duration_seconds=duration,
            complete=complete,
            read_errors_during=end_errors - start_errors,
            peak_extra_ratio=self._extra.peak_ratio,
        )

    def delete(self, key: str, *, expected_version: int | None = None) -> None:
        with self._key_lock(key):
            with self._meta_lock:
                record = self._index.get(key)
                if record is None:
                    raise NotFoundError(key)
                if (
                    expected_version is not None
                    and expected_version != record.ref.version
                ):
                    raise VersionConflict(
                        f"{key}: expected version {expected_version}, "
                        f"found {record.ref.version}"
                    )
            self._remove_record_file(record)
            with self._meta_lock:
                self._index.pop(key, None)
            self._retire_refs([record.ref])

    # ---------------------------------------------------------------- public
    def stats(self) -> StoreStats:
        with self._meta_lock:
            records = list(self._index.values())
            orphan_count = len(self._orphan_refs)
        hot = sum(1 for record in records if record.ref.tier == "hot")
        cold = len(records) - hot
        with self._stats_lock:
            reads = self._reads
            read_errors = self._read_errors
            read_retries = self._read_retries
            migrations = self._migrations
            migration_bytes = self._migration_bytes
            deferred = self._migration_deferred
        return StoreStats(
            objects=len(records),
            hot_objects=hot,
            cold_objects=cold,
            disk_used_bytes=self._disk.used_bytes,
            disk_limit_bytes=self._disk.limit_bytes,
            peak_disk_used_bytes=self._disk.peak_used,
            extra_replica_bytes=self._extra.current_bytes,
            peak_extra_replica_bytes=self._extra.peak_bytes,
            peak_extra_replica_ratio=self._extra.peak_ratio,
            orphan_files=orphan_count,
            reads=reads,
            read_errors=read_errors,
            read_retries=read_retries,
            hot_read_p99_ms=self.governor.latencies.percentile(0.99),
            migrations=migrations,
            migration_bytes=migration_bytes,
            migration_deferred=deferred,
            migration_rate_bytes_per_sec=self.governor.current_rate,
            migration_slowdown=self.governor.slowdown,
        )

    @property
    def disk_used_bytes(self) -> int:
        return self._disk.used_bytes

    @property
    def disk_limit_bytes(self) -> int:
        return self._disk.limit_bytes

    @property
    def peak_disk_used_bytes(self) -> int:
        return self._disk.peak_used

    @property
    def extra_replica_bytes(self) -> int:
        return self._extra.current_bytes

    @property
    def peak_extra_replica_ratio(self) -> float:
        return self._extra.peak_ratio

    def keys(self, tier: str | None = None) -> list[str]:
        with self._meta_lock:
            if tier is None:
                return sorted(self._index)
            return sorted(
                key for key, record in self._index.items() if record.ref.tier == tier
            )

    def __len__(self) -> int:
        return len(self.keys())

    def consistency_report(self, *, deep: bool = True) -> ConsistencyReport:
        with self._meta_lock:
            records = dict(self._index)
            orphan_refs = dict(self._orphan_refs)
            pins = dict(self._pins)
        missing: list[str] = []
        mismatched: list[str] = []
        inconsistent: list[str] = []
        for key, record in records.items():
            path = safe_relative_path(self.root, record.ref.path)
            try:
                stat = path.stat()
            except FileNotFoundError:
                missing.append(record.ref.path)
                continue
            if stat.st_size != record.ref.size:
                mismatched.append(record.ref.path)
                continue
            if deep:
                try:
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                except OSError:
                    missing.append(record.ref.path)
                    continue
                if digest != record.ref.sha256:
                    mismatched.append(record.ref.path)
        referenced = {str(safe_relative_path(self.root, rec.ref.path)) for rec in records.values()}
        expected_orphans = {
            str(safe_relative_path(self.root, ref.path))
            for file_id, ref in orphan_refs.items()
            if pins.get(file_id, 0) > 0
        }
        unexpected: list[str] = []
        for tier_dir in (self.hot_dir, self.cold_dir):
            for path in tier_dir.rglob("*"):
                if not path.is_file():
                    continue
                normalized = str(path)
                if normalized not in referenced and normalized not in expected_orphans:
                    unexpected.append(normalized)
        for file_id, ref in orphan_refs.items():
            if pins.get(file_id, 0) <= 0:
                inconsistent.append(ref.path)
        return ConsistencyReport(
            checked=len(records),
            inconsistent_keys=tuple(sorted(inconsistent)),
            missing_files=tuple(sorted(missing)),
            digest_mismatches=tuple(sorted(mismatched)),
            unexpected_files=tuple(sorted(unexpected)),
        )

    def close(self) -> None:
        """Flush metadata directories; all foreground calls are synchronous."""
        if self._fsync:
            for directory in (self.meta_dir, self.hot_dir, self.cold_dir):
                self._sync_dir(directory)

    def __enter__(self) -> "TieredStore":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()




