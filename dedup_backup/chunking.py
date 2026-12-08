"""Deterministic content-defined chunking.

Fixed-size chunks miss reuse whenever an edit shifts file boundaries.  The
gear hash below finds boundaries from local content, so similar versions of
a file produce the same chunk ids for unchanged regions.  Every emitted chunk
is content-addressed by its SHA-256 digest.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from typing import Iterator

MASK64 = (1 << 64) - 1


def _splitmix64(value: int) -> int:
    """Deterministic 64-bit mixer used to generate the gear table."""
    state = (value + 0x9E3779B97F4A7C15) & MASK64
    mixed = state
    mixed = ((mixed ^ (mixed >> 30)) * 0xBF58476D1CE4E5B9) & MASK64
    mixed = ((mixed ^ (mixed >> 27)) * 0x94D049BB133111EB) & MASK64
    return mixed ^ (mixed >> 31)


GEAR_TABLE: tuple[int, ...] = tuple(_splitmix64(index + 1) for index in range(256))


@dataclass(frozen=True, slots=True)
class ChunkPlan:
    """One content-addressed region inside a file."""

    chunk_id: str
    offset: int
    length: int

    @property
    def end(self) -> int:
        return self.offset + self.length


def _boundary_mask(target_size: int) -> int:
    bits = max(1, math.ceil(math.log2(max(2, target_size))))
    return (1 << bits) - 1


def iter_chunk_plan(
    data: bytes | bytearray | memoryview,
    *,
    min_size: int = 4096,
    target_size: int = 16384,
    max_size: int = 65536,
) -> Iterator[ChunkPlan]:
    """Yield :class:`ChunkPlan` values for ``data``.

    Chunk sizes stay in ``[min_size, max_size]`` except for a final tail that
    may be shorter.  The algorithm is deterministic and uses only stdlib.
    """
    if min_size <= 0 or target_size <= 0 or max_size <= 0:
        raise ValueError("chunk sizes must be positive")
    if not (min_size <= target_size <= max_size):
        raise ValueError("require min_size <= target_size <= max_size")

    view = memoryview(data)
    total = len(view)
    if total == 0:
        return

    mask = _boundary_mask(target_size)
    start = 0
    gear_hash = 0

    for position, byte in enumerate(view):
        # The rolling state is intentionally not reset at a cut.  Its shift
        # history makes each boundary depend on the nearby content, allowing
        # unchanged regions after a small edit to regain the same boundaries.
        gear_hash = ((gear_hash << 1) & MASK64) ^ GEAR_TABLE[byte]
        current_length = position - start + 1
        cut = current_length >= max_size
        if not cut and current_length >= min_size and (gear_hash & mask) == 0:
            cut = True

        if cut:
            chunk = bytes(view[start : position + 1])
            chunk_id = hashlib.sha256(chunk).hexdigest()
            yield ChunkPlan(chunk_id, start, len(chunk))
            start = position + 1

    if start < total:
        tail = bytes(view[start:total])
        yield ChunkPlan(hashlib.sha256(tail).hexdigest(), start, len(tail))


def chunk_bytes(data: bytes | bytearray | memoryview, plan: ChunkPlan) -> bytes:
    """Return the bytes described by a chunk plan."""
    return bytes(memoryview(data)[plan.offset : plan.end])


def sha256_hex(data: bytes | bytearray | memoryview) -> str:
    return hashlib.sha256(bytes(data)).hexdigest()
