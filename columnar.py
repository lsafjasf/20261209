"""Columnar filter engine with null-safe, stats-safe block pruning.

Correctness rules:
- NULL cells never satisfy comparison predicates (SQL three-valued logic).
- NaN cells never satisfy any comparison predicate.
- Block statistics are used for pruning only after validation. Abnormal
  stats (min > max, negative counts, NaN bounds, ...) make the block
  untrustworthy: it is rescanned once and its stats are rebuilt
  (self-heal), so a bad block costs at most one extra block scan and
  never a wrong result.
- Blocks are immutable, so truthful stats stay truthful: once a block's
  stats are verified against its data (on scan, or via a bounded audit
  of pruned blocks, <= ~10% extra scan), they are trusted forever.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any, List, Optional, Sequence

COMPARE_OPS = ("eq", "ne", "lt", "le", "gt", "ge")
ALL_OPS = COMPARE_OPS + ("in", "is_null", "is_not_null")


def _is_nan(v: Any) -> bool:
    return isinstance(v, float) and math.isnan(v)


@dataclass
class BlockStats:
    row_count: int
    null_count: int
    min: Any = None
    max: Any = None
    nan_count: int = 0

    @property
    def comparable_count(self) -> int:
        return self.row_count - self.null_count - self.nan_count


def build_stats(values: Sequence[Any]) -> BlockStats:
    n = len(values)
    null_count = values.count(None)
    # v == v excludes NaN; None excluded explicitly. C-speed passes.
    comp = [v for v in values if v is not None and v == v]
    lo = min(comp) if comp else None
    hi = max(comp) if comp else None
    nan_count = n - null_count - len(comp)
    return BlockStats(n, null_count, lo, hi, nan_count)


def stats_are_valid(s: BlockStats) -> bool:
    if s.row_count < 0:
        return False
    if not 0 <= s.null_count <= s.row_count:
        return False
    if not 0 <= s.nan_count <= s.row_count:
        return False
    if s.null_count + s.nan_count > s.row_count:
        return False
    if s.comparable_count == 0:
        return True  # min/max are never consulted in this case
    if s.min is None or s.max is None:
        return False
    if _is_nan(s.min) or _is_nan(s.max):
        return False
    try:
        return bool(s.min <= s.max)
    except TypeError:
        return False


def _prunable(s: BlockStats, op: str, value: Any) -> bool:
    """True only when valid stats prove no row in the block can match."""
    if op == "is_null":
        return s.null_count == 0
    if op == "is_not_null":
        return s.null_count == s.row_count
    if s.comparable_count == 0:
        return True  # only NULL/NaN cells: no comparison can match
    lo, hi = s.min, s.max
    if op == "eq":
        return value < lo or value > hi
    if op == "ne":
        return lo == hi == value
    if op == "lt":
        return lo >= value
    if op == "le":
        return lo > value
    if op == "gt":
        return hi <= value
    if op == "ge":
        return hi < value
    if op == "in":
        return all(v is None or _is_nan(v) or v < lo or v > hi for v in value)
    raise ValueError(f"unknown op: {op}")


def _scan_block(values: Sequence[Any], op: str, value: Any) -> List[int]:
    """Row-exact evaluation. NULL/NaN cells never match comparisons."""
    if op == "eq":
        return [i for i, c in enumerate(values) if c == value]
    if op == "ne":
        return [i for i, c in enumerate(values)
                if c is not None and c == c and c != value]
    if op == "lt":
        return [i for i, c in enumerate(values) if c is not None and c < value]
    if op == "le":
        return [i for i, c in enumerate(values) if c is not None and c <= value]
    if op == "gt":
        return [i for i, c in enumerate(values) if c is not None and c > value]
    if op == "ge":
        return [i for i, c in enumerate(values) if c is not None and c >= value]
    if op == "in":
        vals = {v for v in value if v is not None and not _is_nan(v)}
        return [i for i, c in enumerate(values) if c in vals]
    if op == "is_null":
        return [i for i, c in enumerate(values) if c is None]
    if op == "is_not_null":
        return [i for i, c in enumerate(values) if c is not None]
    raise ValueError(f"unknown op: {op}")


class ColumnBlock:
    def __init__(self, values: Sequence[Any], stats: Optional[BlockStats] = None):
        self.values = values
        if stats is None:
            self.stats = build_stats(values)
            self.verified = True   # we computed it from the data ourselves
        else:
            self.stats = stats     # external stats: trusted only after checks
            self.verified = False


@dataclass
class QueryResult:
    rows: List[int]           # global row indices across the column
    rows_scanned: int         # rows actually examined (correctness cost)
    blocks_pruned: int        # blocks skipped via validated stats
    blocks_rescanned: int     # blocks whose abnormal stats forced a rescan
    latency_ms: float


class ColumnStore:
    """A column partitioned into blocks, each carrying min/max/null stats."""

    def __init__(self, blocks: Sequence[ColumnBlock]):
        self.blocks = list(blocks)
        self._audit_cursor = 0
        self._offsets = []
        pos = 0
        for b in self.blocks:
            self._offsets.append(pos)
            pos += len(b.values)
        self.row_count = pos

    _AUDIT_EVERY = 10  # audit ~1/10 of unverified pruned blocks

    def filter(self, op: str, value: Any = None) -> QueryResult:
        if op not in ALL_OPS:
            raise ValueError(f"unknown op: {op}")
        start = time.perf_counter()
        rows: List[int] = []
        scanned = pruned = rescanned = 0

        # A NULL/NaN comparison target can never match: skip all I/O.
        if op in COMPARE_OPS and (value is None or _is_nan(value)):
            return QueryResult(rows, 0, len(self.blocks), 0, 0.0)
        if op == "in":
            value = [v for v in value if v is not None and not _is_nan(v)]
            if not value:
                return QueryResult(rows, 0, len(self.blocks), 0, 0.0)

        for block, base in zip(self.blocks, self._offsets):
            stats = block.stats
            if stats is None or not stats_are_valid(stats):
                # Abnormal stats: never trust, never skip. Rescan the block
                # once and rebuild its stats so later queries prune again.
                rescanned += 1
                scanned += len(block.values)
                block.stats = build_stats(block.values)
                block.verified = True
                rows.extend(base + i
                            for i in _scan_block(block.values, op, value))
                continue
            if _prunable(stats, op, value):
                if not block.verified:
                    # Bounded audit: verify ~1/10 of unverified pruned blocks
                    # against their data, catching valid-looking but lying
                    # stats. Cost stays within the +10% scan allowance.
                    if self._audit_cursor % self._AUDIT_EVERY == 0:
                        scanned += len(block.values)
                        actual = build_stats(block.values)
                        if actual != stats:
                            block.stats = actual  # heal, then exact-eval
                            rows.extend(
                                base + i
                                for i in _scan_block(block.values, op, value))
                        block.verified = True
                    self._audit_cursor += 1
                pruned += 1
                continue
            scanned += len(block.values)
            rows.extend(base + i for i in _scan_block(block.values, op, value))
            if not block.verified:
                # Opportunistic check while rows are already in hand.
                actual = build_stats(block.values)
                if actual != stats:
                    block.stats = actual
                block.verified = True

        latency = (time.perf_counter() - start) * 1000.0
        return QueryResult(rows, scanned, pruned, rescanned, latency)
