"""Create a bounded-memory block delta between two files."""

from __future__ import annotations

import hashlib
import os
import time
from pathlib import Path

from .format import PatchHeader, hash_file, write_patch_atomic

DEFAULT_BLOCK_SIZE = 4096
WRITE_BATCH = 4 << 20
MAX_BLOCK_SIZE = 64 << 20


def _read_exact(fd: int, size: int, offset: int) -> bytes:
    data = os.pread(fd, size, offset)
    if len(data) != size:
        raise OSError(f"short read at offset {offset}: expected {size}")
    return data


def _block_key(data: bytes) -> tuple[int, bytes]:
    return len(data), hashlib.blake2b(data, digest_size=16).digest()


def _build_ops(base_fd: int, target_fd: int, base_size: int,
               target_size: int, block_size: int):
    base_map: dict[tuple[int, bytes], int] = {}
    for offset in range(0, base_size, block_size):
        size = min(block_size, base_size - offset)
        base_map.setdefault(_block_key(_read_exact(base_fd, size, offset)), offset)

    pending_copy: tuple[int, int] | None = None
    pending_write = bytearray()

    def flush_copy():
        nonlocal pending_copy
        if pending_copy is not None:
            result = ("copy", pending_copy[0], pending_copy[1])
            pending_copy = None
            return result
        return None

    def flush_write():
        if pending_write:
            data = bytes(pending_write)
            pending_write.clear()
            return ("write", data, len(data))
        return None

    for offset in range(0, target_size, block_size):
        size = min(block_size, target_size - offset)
        data = _read_exact(target_fd, size, offset)
        source_offset = base_map.get(_block_key(data))
        if source_offset is not None:
            item = flush_write()
            if item is not None:
                yield item
            if pending_copy is not None:
                previous_offset, previous_length = pending_copy
                if previous_offset + previous_length == source_offset:
                    pending_copy = (
                        previous_offset, previous_length + size
                    )
                else:
                    item = flush_copy()
                    if item is not None:
                        yield item
                    pending_copy = (source_offset, size)
            else:
                pending_copy = (source_offset, size)
        else:
            item = flush_copy()
            if item is not None:
                yield item
            pending_write.extend(data)
            if len(pending_write) >= WRITE_BATCH:
                item = flush_write()
                if item is not None:
                    yield item

    item = flush_copy()
    if item is not None:
        yield item
    item = flush_write()
    if item is not None:
        yield item


def create_patch(
    base_path: os.PathLike[str] | str,
    target_path: os.PathLike[str] | str,
    patch_path: os.PathLike[str] | str,
    block_size: int = DEFAULT_BLOCK_SIZE,
) -> tuple[PatchHeader, str, int]:
    """Create a patch atomically; return (header, body_sha256, patch_size)."""
    if block_size <= 0 or block_size > MAX_BLOCK_SIZE:
        raise ValueError(f"block_size must be between 1 and {MAX_BLOCK_SIZE}")
    base_size, base_sha = hash_file(base_path)
    target_size, target_sha = hash_file(target_path)
    header = PatchHeader(
        version=1,
        base_size=base_size,
        target_size=target_size,
        base_sha256=base_sha,
        target_sha256=target_sha,
        block_size=block_size,
        generator="fixed-block-v1",
        created_at=int(time.time()),
    )
    base_fd = os.open(Path(base_path), os.O_RDONLY)
    target_fd = os.open(Path(target_path), os.O_RDONLY)
    try:
        digest, patch_size = write_patch_atomic(
            patch_path,
            header,
            _build_ops(base_fd, target_fd, base_size, target_size, block_size),
        )
    finally:
        os.close(target_fd)
        os.close(base_fd)
    return header, digest, patch_size
