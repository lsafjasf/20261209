"""Atomic, crash-safe filesystem primitives."""

from __future__ import annotations

import os
import secrets
import shutil


def fsync_dir(path: str) -> None:
    """Best-effort directory fsync (unsupported on a few filesystems)."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def temp_name(tmp_dir: str, prefix: str) -> str:
    return os.path.join(
        tmp_dir, f"{prefix}-{os.getpid()}-{secrets.token_hex(8)}"
    )


def atomic_write(
    path: str,
    data: bytes,
    tmp_dir: str,
    *,
    fsync: bool = True,
) -> None:
    """Replace *path* with *data* without ever exposing a partial file."""
    tmp = temp_name(tmp_dir, os.path.basename(path))
    try:
        with open(tmp, "wb") as handle:
            handle.write(data)
            handle.flush()
            if fsync:
                os.fsync(handle.fileno())
        os.replace(tmp, path)
        if fsync:
            fsync_dir(os.path.dirname(path) or ".")
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def remove_tree(path: str) -> int:
    """Remove a staging/version tree, returning the number of entries removed."""
    removed = 0
    try:
        iterator = os.scandir(path)
    except FileNotFoundError:
        return 0
    with iterator:
        for entry in iterator:
            removed += 1
            if entry.is_dir(follow_symlinks=False):
                removed += remove_tree(entry.path)
            else:
                try:
                    os.unlink(entry.path)
                except FileNotFoundError:
                    pass
    try:
        os.rmdir(path)
    except FileNotFoundError:
        pass
    return removed


def safe_relpath(path: str) -> str:
    """Normalise a consumer-supplied path and reject escapes."""
    if not isinstance(path, str) or not path:
        raise ValueError("path must be a non-empty string")
    if os.path.isabs(path):
        raise ValueError("absolute paths are not allowed")
    parts = path.replace(os.sep, "/").split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("path traversal is not allowed")
    return "/".join(parts)


def allocated_bytes(path: str, seen_inodes: set[tuple[int, int]] | None = None) -> int:
    """Physical bytes reachable below *path*, counting hard links once."""
    seen = seen_inodes if seen_inodes is not None else set()
    total = 0

    def account(st: os.stat_result) -> None:
        nonlocal total
        inode = (st.st_dev, st.st_ino)
        if inode in seen:
            return
        seen.add(inode)
        total += st.st_blocks * 512

    def visit(p: str) -> None:
        try:
            st = os.stat(p, follow_symlinks=False)
        except FileNotFoundError:
            return
        account(st)
        if os.path.isdir(p) and not os.path.islink(p):
            try:
                entries = os.scandir(p)
            except FileNotFoundError:
                return
            with entries:
                for entry in entries:
                    visit(entry.path)

    visit(path)
    return total


def copy_or_link(src: str, dst: str) -> None:
    """Hard-link *src* to *dst*, falling back to a copy if linking is unsupported."""
    try:
        os.link(src, dst)
    except OSError:
        shutil.copyfile(src, dst)
