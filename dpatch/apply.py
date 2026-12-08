"""Transactional patch application with idempotence and one-step rollback."""

from __future__ import annotations

import fcntl
import json
import os
import secrets
import tempfile
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from .format import (
    HASH_CHUNK,
    PatchError,
    PatchHeader,
    PatchReader,
    hash_fd,
    hash_file,
)

BACKUP_SUFFIX = ".dpatch-backup"
STATE_SUFFIX = ".dpatch-state.json"
LOCK_SUFFIX = ".dpatch.lock"


@dataclass(frozen=True)
class ApplyResult:
    status: str
    path: str
    base_sha256: str
    target_sha256: str
    backup_path: str | None
    patch_sha256: str | None
    temporary_mode: str | None
    elapsed_seconds: float

    def to_dict(self) -> dict:
        return asdict(self)


class _DestinationLock:
    def __init__(self, path: Path, timeout: float | None):
        self.path = Path(str(path) + LOCK_SUFFIX)
        self.timeout = timeout
        self.stream = None

    def __enter__(self) -> "_DestinationLock":
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.stream = open(self.path, "a+b")
        deadline = None if self.timeout is None else time.monotonic() + self.timeout
        while True:
            try:
                fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if deadline is not None and time.monotonic() >= deadline:
                    self.stream.close()
                    self.stream = None
                    raise TimeoutError(f"timed out waiting for {self.path}")
                time.sleep(0.05)
        return self

    def __exit__(self, *_exc_info: object) -> None:
        if self.stream is not None:
            fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
            self.stream.close()
            self.stream = None


def _real_path(path: os.PathLike[str] | str) -> Path:
    candidate = Path(path)
    if candidate.is_symlink():
        return Path(os.path.realpath(candidate))
    return candidate


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    view = memoryview(data)
    while view:
        written = os.pwrite(fd, view, offset)
        if written == 0:
            raise OSError("short write while rebuilding target")
        offset += written
        view = view[written:]


def _copy_range(src_fd: int, dst_fd: int, src_offset: int,
                dst_offset: int, length: int) -> None:
    copied = 0
    try:
        while copied < length:
            count = min(HASH_CHUNK, length - copied)
            amount = os.copy_file_range(
                src_fd,
                dst_fd,
                count,
                offset_src=src_offset + copied,
                offset_dst=dst_offset + copied,
            )
            if amount == 0:
                break
            copied += amount
    except OSError:
        pass
    while copied < length:
        count = min(HASH_CHUNK, length - copied)
        data = os.pread(src_fd, count, src_offset + copied)
        if not data:
            raise PatchError("source file ended while copying a patch range")
        _pwrite_all(dst_fd, data, dst_offset + copied)
        copied += len(data)


def _copy_file(src: Path, dst_path: Path) -> None:
    src_fd = os.open(src, os.O_RDONLY)
    dst_fd = os.open(dst_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        size = os.fstat(src_fd).st_size
        _copy_range(src_fd, dst_fd, 0, 0, size)
        os.fsync(dst_fd)
    finally:
        os.close(dst_fd)
        os.close(src_fd)


def _try_reflink(src_fd: int, dst_fd: int) -> bool:
    """CoW-clone source into destination when the filesystem supports it."""
    try:
        fcntl.ioctl(dst_fd, 0x40049409, src_fd)
    except OSError:
        return False
    return True


def _make_backup(dest: Path) -> Path:
    backup = Path(str(dest) + BACKUP_SUFFIX)
    tmp = dest.parent / (
        f".{dest.name}.dpatch-backup-{os.getpid()}-{secrets.token_hex(8)}"
    )
    try:
        os.link(dest, tmp, follow_symlinks=False)
    except OSError:
        _copy_file(dest, tmp)
    os.replace(tmp, backup)
    _fsync_dir(dest.parent)
    return backup


def _write_state(dest: Path, header: PatchHeader, patch_digest: str,
                 backup: Path | None) -> Path:
    state = Path(str(dest) + STATE_SUFFIX)
    data = {
        "version": 1,
        "path": str(dest),
        "base_size": header.base_size,
        "target_size": header.target_size,
        "base_sha256": header.base_sha256,
        "target_sha256": header.target_sha256,
        "patch_body_sha256": patch_digest,
        "backup_path": None if backup is None else str(backup),
        "prepared_at": int(time.time()),
    }
    tmp = dest.parent / (
        f".{dest.name}.dpatch-state-{os.getpid()}-{secrets.token_hex(8)}"
    )
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        payload = json.dumps(data, separators=(",", ":"), sort_keys=True).encode()
        _pwrite_all(fd, payload, 0)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, state)
    _fsync_dir(dest.parent)
    return state


def _cleanup_stale_temps(dest: Path) -> None:
    for pattern in (
        f".{dest.name}.dpatch-out-*",
        f".{dest.name}.dpatch-backup-*",
        f".{dest.name}.dpatch-state-*",
    ):
        for candidate in dest.parent.glob(pattern):
            try:
                candidate.unlink()
            except FileNotFoundError:
                pass


def _rebuild_target(src_fd: int, tmp_fd: int, reader: PatchReader,
                    prefilled: bool) -> None:
    output_size = 0
    target_size = reader.header.target_size
    while True:
        op = reader.next_op()
        if op is None:
            break
        kind, offset, length = op
        if kind == "copy":
            if prefilled and offset == output_size:
                pass
            else:
                _copy_range(src_fd, tmp_fd, offset, output_size, length)
            output_size += length
        else:
            remaining = length
            while remaining:
                data = reader.read_payload()
                if not data:
                    raise PatchError("empty write payload")
                _pwrite_all(tmp_fd, data, output_size)
                output_size += len(data)
                remaining -= len(data)
        if output_size > target_size:
            raise PatchError("patch produced more bytes than target size")
    reader.finish()
    if output_size != target_size:
        raise PatchError(
            f"patch produced {output_size} bytes, expected {target_size}"
        )
    if prefilled:
        os.ftruncate(tmp_fd, target_size)


def apply_patch(
    target_path: os.PathLike[str] | str,
    patch_path: os.PathLike[str] | str,
    output_path: os.PathLike[str] | str | None = None,
    backup: bool = True,
    lock_timeout: float | None = None,
    use_reflink: bool = True,
) -> ApplyResult:
    """Apply a patch atomically.

    ``target_path`` is the source file. If ``output_path`` is omitted the
    source path is replaced in place. Re-applying a completed patch is a
    successful no-op when the destination already matches the target hash.
    """
    started = time.perf_counter()
    source = _real_path(target_path)
    dest = source if output_path is None else _real_path(output_path)
    if not source.is_file():
        raise FileNotFoundError(str(source))
    dest.parent.mkdir(parents=True, exist_ok=True)

    with _DestinationLock(dest, lock_timeout):
        _cleanup_stale_temps(dest)
        reader = PatchReader(patch_path)
        state_path: Path | None = None
        tmp_path: Path | None = None
        committed = False
        try:
            header = reader.header
            dest_exists = dest.exists()
            if dest_exists and not dest.is_file():
                raise PatchError(f"destination is not a regular file: {dest}")
            if dest_exists:
                dest_size, dest_sha = hash_file(dest)
            else:
                dest_size, dest_sha = -1, None

            same_file = dest_exists and os.path.samefile(source, dest)
            if (dest_size, dest_sha) == (
                header.target_size, header.target_sha256
            ):
                reader.close()
                return ApplyResult(
                    status="already_applied",
                    path=str(dest),
                    base_sha256=header.base_sha256,
                    target_sha256=header.target_sha256,
                    backup_path=None,
                    patch_sha256=None,
                    temporary_mode=None,
                    elapsed_seconds=time.perf_counter() - started,
                )
            if same_file:
                base_size, base_sha = dest_size, dest_sha
            else:
                base_size, base_sha = hash_file(source)
            if (base_size, base_sha) != (header.base_size, header.base_sha256):
                raise PatchError("source file does not match the patch base")

            if dest_exists and not same_file and dest_sha != header.base_sha256:
                raise PatchError(
                    "destination matches neither the patch base nor target"
                )

            mode_source = dest if dest_exists else source
            mode = os.stat(mode_source).st_mode & 0o7777
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{dest.name}.dpatch-out-", dir=dest.parent
            )
            tmp_path = Path(tmp_name)
            src_fd = os.open(source, os.O_RDONLY)
            try:
                actual_base = hash_fd(src_fd, header.base_size)
                if actual_base != (header.base_size, header.base_sha256):
                    raise PatchError("source changed before patching began")
                prefilled = use_reflink and _try_reflink(src_fd, fd)
                if not prefilled:
                    os.ftruncate(fd, 0)
                _rebuild_target(src_fd, fd, reader, prefilled)
                actual_target = hash_fd(fd, header.target_size)
                if actual_target != (
                    header.target_size, header.target_sha256
                ):
                    raise PatchError("rebuilt target failed SHA-256 verification")
                actual_base = hash_fd(src_fd, header.base_size)
                if actual_base != (header.base_size, header.base_sha256):
                    raise PatchError("source changed while patch was applied")
                os.fchmod(fd, mode)
                os.fsync(fd)
            finally:
                os.close(src_fd)
                os.close(fd)

            patch_digest = reader.patch_digest
            if patch_digest is None:
                raise PatchError("patch was not fully verified")
            backup_path: Path | None = None
            if backup and dest_exists:
                backup_path = _make_backup(dest)
            state_path = _write_state(dest, header, patch_digest, backup_path)
            os.replace(tmp_path, dest)
            committed = True
            tmp_path = None
            _fsync_dir(dest.parent)
            return ApplyResult(
                status="applied",
                path=str(dest),
                base_sha256=header.base_sha256,
                target_sha256=header.target_sha256,
                backup_path=None if backup_path is None else str(backup_path),
                patch_sha256=patch_digest,
                temporary_mode="reflink" if prefilled else "copy",
                elapsed_seconds=time.perf_counter() - started,
            )
        finally:
            reader.close()
            if tmp_path is not None and not committed:
                try:
                    tmp_path.unlink()
                except FileNotFoundError:
                    pass
            if state_path is not None and not committed:
                try:
                    state_path.unlink()
                except FileNotFoundError:
                    pass


def rollback_patch(
    target_path: os.PathLike[str] | str,
    patch_path: os.PathLike[str] | str,
    backup_path: os.PathLike[str] | str | None = None,
    lock_timeout: float | None = None,
) -> ApplyResult:
    """Atomically restore the pre-apply hardlink backup."""
    started = time.perf_counter()
    target = _real_path(target_path)
    backup = (
        Path(str(target) + BACKUP_SUFFIX)
        if backup_path is None
        else _real_path(backup_path)
    )
    with _DestinationLock(target, lock_timeout):
        with PatchReader(patch_path) as reader:
            header = reader.header
        current_size, current_sha = hash_file(target)
        if (current_size, current_sha) == (
            header.base_size, header.base_sha256
        ):
            try:
                Path(str(target) + STATE_SUFFIX).unlink()
                _fsync_dir(target.parent)
            except FileNotFoundError:
                pass
            return ApplyResult(
                status="already_rolled_back",
                path=str(target),
                base_sha256=header.base_sha256,
                target_sha256=header.target_sha256,
                backup_path=str(backup),
                patch_sha256=None,
                temporary_mode=None,
                elapsed_seconds=time.perf_counter() - started,
            )
        if (current_size, current_sha) != (
            header.target_size, header.target_sha256
        ):
            raise PatchError("current file is not the patched target")
        if not backup.is_file():
            raise FileNotFoundError(f"backup not found: {backup}")
        backup_size, backup_sha = hash_file(backup)
        if (backup_size, backup_sha) != (
            header.base_size, header.base_sha256
        ):
            raise PatchError("backup does not match the patch base")
        os.replace(backup, target)
        _fsync_dir(target.parent)
        for suffix in (STATE_SUFFIX,):
            try:
                Path(str(target) + suffix).unlink()
            except FileNotFoundError:
                pass
        return ApplyResult(
            status="rolled_back",
            path=str(target),
            base_sha256=header.base_sha256,
            target_sha256=header.target_sha256,
            backup_path=str(backup),
            patch_sha256=None,
            temporary_mode=None,
            elapsed_seconds=time.perf_counter() - started,
        )


def inspect_patch(patch_path: os.PathLike[str] | str) -> dict:
    """Fully verify a patch and report operation statistics."""
    with PatchReader(patch_path) as reader:
        copy_ops = write_ops = copy_bytes = write_bytes = 0
        while True:
            op = reader.next_op()
            if op is None:
                break
            kind, _offset, length = op
            if kind == "copy":
                copy_ops += 1
                copy_bytes += length
            else:
                write_ops += 1
                write_bytes += length
                remaining = length
                while remaining:
                    data = reader.read_payload()
                    remaining -= len(data)
        reader.finish()
        return {
            "header": asdict(reader.header),
            "patch_body_sha256": reader.patch_digest,
            "copy_ops": copy_ops,
            "write_ops": write_ops,
            "copy_bytes": copy_bytes,
            "write_bytes": write_bytes,
        }
