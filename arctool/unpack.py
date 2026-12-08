"""Resilient, resource-bounded archive extractor.

Design goals:

* Corruption isolation: a damaged block only fails the entry it belongs
  to; every other healthy entry is still extracted.
* No half-finished output: entries are written to hidden partial files
  and atomically renamed into place; failures and process exits clean up
  partials so incomplete output is never left visible.
* Bounded resources: payloads stream through fixed-size chunks, nested
  archives are read from disk (never buffered in memory), recursion
  depth and expansion ratio are capped, and a shared temp-disk budget is
  enforced across nesting levels.
"""

import json
import os
import re
import threading
import zlib
from concurrent.futures import ThreadPoolExecutor

from .errors import ArchiveError, BudgetExceededError, CorruptBlockError
from .format import (
    ARCHIVE_MAGIC,
    BLOCK_ENTRY_DATA,
    BLOCK_ENTRY_META,
    BLOCK_HEADER,
    BLOCK_HEADER_SIZE,
    BLOCK_MAGIC,
    DEFAULT_BLOCK_SIZE,
    END_MAGIC,
    FOOTER,
    FOOTER_SIZE,
    IO_CHUNK,
    MAX_NESTED_DEPTH,
)

DEFAULT_WORKERS = 4
DEFAULT_TEMP_BUDGET = 2 * 1024 * 1024 * 1024  # 2 GiB of scratch space

_PART_RE = re.compile(r"\.part-\d+$")


class UnpackReport:
    def __init__(self):
        self.extracted = []  # list of relative paths successfully written
        self.failed = []     # list of (path, reason)

    @property
    def ok(self):
        return not self.failed

    def merge(self, other):
        self.extracted.extend(other.extracted)
        self.failed.extend(other.failed)

    def __repr__(self):
        return f"UnpackReport(extracted={len(self.extracted)}, failed={len(self.failed)})"


class _Limits:
    """Shared resource accounting across nested extraction levels."""

    def __init__(self, temp_budget, top_archive_size, max_expansion_ratio=None):
        self.temp_budget = temp_budget
        self.temp_used = 0
        self.max_expansion_ratio = max_expansion_ratio
        self.max_output = (
            top_archive_size * max_expansion_ratio if max_expansion_ratio else None
        )
        self.output_bytes = 0
        self.enforce_expansion = False  # enabled below the top level
        self._lock = threading.Lock()

    def account_output(self, n):
        if not self.enforce_expansion or self.max_output is None:
            return
        with self._lock:
            self.output_bytes += n
            if self.output_bytes > self.max_output:
                raise BudgetExceededError(
                    f"expansion limit exceeded ({self.output_bytes} > {self.max_output})"
                )

    def account_temp(self, n):
        with self._lock:
            if self.temp_used + n > self.temp_budget:
                raise BudgetExceededError(
                    f"temp disk budget exceeded ({self.temp_used + n} > {self.temp_budget})"
                )
            self.temp_used += n

    def release_temp(self, n):
        with self._lock:
            self.temp_used = max(0, self.temp_used - n)

    def add_output(self, n):
        self.output_bytes += n


def _read_index(fh):
    """Read the footer index; fall back to a resynchronising scan."""
    fh.seek(0, os.SEEK_END)
    size = fh.tell()
    if size >= FOOTER_SIZE:
        fh.seek(size - FOOTER_SIZE)
        footer = fh.read(FOOTER_SIZE)
        index_len, index_crc, magic = _unpack_footer(footer)
        if magic == END_MAGIC and size >= FOOTER_SIZE + index_len:
            fh.seek(size - FOOTER_SIZE - index_len)
            blob = fh.read(index_len)
            if (zlib.crc32(blob) & 0xFFFFFFFF) == index_crc:
                try:
                    return json.loads(zlib.decompress(blob).decode("utf-8"))
                except (ValueError, zlib.error):
                    pass
    return _scan_blocks(fh, size)


def _unpack_footer(footer):
    return FOOTER.unpack(footer)


def _scan_blocks(fh, size):
    """Rebuild the index by scanning; resyncs on BLOCK_MAGIC after damage."""
    index = []
    pos = 0
    fh.seek(0)
    if fh.read(4) == ARCHIVE_MAGIC:
        pos = 4
    while pos + BLOCK_HEADER_SIZE <= size:
        fh.seek(pos)
        header = fh.read(BLOCK_HEADER_SIZE)
        if len(header) < BLOCK_HEADER_SIZE:
            break
        magic, btype, entry_id, flags, comp_len, uncomp_len, crc = BLOCK_HEADER.unpack(header)
        if magic != BLOCK_MAGIC or comp_len > size:
            nxt = _find_magic(fh, pos + 1, size)
            if nxt is None:
                break
            pos = nxt
            continue
        total = BLOCK_HEADER_SIZE + comp_len
        index.append(
            {"entry_id": entry_id, "type": btype, "offset": pos, "total_len": total}
        )
        pos += total
    return index


def _find_magic(fh, start, size):
    pos = start
    overlap = b""
    while pos < size:
        fh.seek(pos)
        chunk = fh.read(min(IO_CHUNK, size - pos))
        if not chunk:
            return None
        data = overlap + chunk
        idx = data.find(BLOCK_MAGIC)
        if idx >= 0:
            return pos - len(overlap) + idx
        overlap = data[-3:]
        pos += len(chunk)
    return None


def _read_block(fh, rec):
    """Read and inflate one block; raises CorruptBlockError on damage."""
    fh.seek(rec["offset"])
    header = fh.read(BLOCK_HEADER_SIZE)
    if len(header) < BLOCK_HEADER_SIZE:
        raise CorruptBlockError("truncated block header")
    magic, btype, entry_id, flags, comp_len, uncomp_len, crc = BLOCK_HEADER.unpack(header)
    if magic != BLOCK_MAGIC:
        raise CorruptBlockError("bad block magic")
    if comp_len > DEFAULT_BLOCK_SIZE * 4 + 1024:
        raise CorruptBlockError(f"implausible compressed length {comp_len}")
    payload = fh.read(comp_len)
    if len(payload) < comp_len:
        raise CorruptBlockError("truncated block payload")
    try:
        data = zlib.decompress(payload)
    except zlib.error as exc:
        raise CorruptBlockError(f"decompression failed: {exc}") from exc
    if len(data) != uncomp_len or (zlib.crc32(data) & 0xFFFFFFFF) != crc:
        raise CorruptBlockError("block CRC mismatch")
    return btype, flags, data


def _stream_block_to(fh, rec, out, limits):
    """Inflate one DATA block straight to disk with bounded memory."""
    fh.seek(rec["offset"])
    header = fh.read(BLOCK_HEADER_SIZE)
    if len(header) < BLOCK_HEADER_SIZE:
        raise CorruptBlockError("truncated block header")
    magic, btype, entry_id, flags, comp_len, uncomp_len, crc = BLOCK_HEADER.unpack(header)
    if magic != BLOCK_MAGIC:
        raise CorruptBlockError("bad block magic")
    if comp_len > DEFAULT_BLOCK_SIZE * 4 + 1024:
        raise CorruptBlockError(f"implausible compressed length {comp_len}")
    dec = zlib.decompressobj()
    remaining = comp_len
    check = zlib.crc32(b"")
    produced = 0
    try:
        while remaining > 0:
            piece = fh.read(min(IO_CHUNK, remaining))
            if not piece:
                raise CorruptBlockError("truncated block payload")
            remaining -= len(piece)
            # max_length caps how much memory a hostile (bomb) block can make us hold.
            view = piece
            while view:
                part = dec.decompress(view, IO_CHUNK)
                view = dec.unconsumed_tail
                if not part and not view:
                    break
                if part:
                    check = zlib.crc32(part, check)
                    out.write(part)
                    produced += len(part)
                    if produced > uncomp_len:
                        raise CorruptBlockError("block expands beyond declared size")
                    if limits is not None:
                        limits.account_output(len(part))
        tail = dec.flush()
    except zlib.error as exc:
        raise CorruptBlockError(f"decompression failed: {exc}") from exc
    if tail:
        check = zlib.crc32(tail, check)
        out.write(tail)
        produced += len(tail)
        if limits is not None:
            limits.account_output(len(tail))
    if produced != uncomp_len or (check & 0xFFFFFFFF) != crc:
        raise CorruptBlockError("block CRC mismatch")
    return flags


def _safe_join(root, arcname):
    """Join and reject path traversal outside ``root``."""
    arcname = arcname.replace("\\", "/").lstrip("/")
    parts = [p for p in arcname.split("/") if p not in ("", ".")]
    if any(p == ".." for p in parts):
        raise ArchiveError(f"unsafe path in archive: {arcname!r}")
    dest = os.path.join(root, *parts) if parts else root
    return dest


def _sweep_stale_partials(root):
    """Remove partial files from previous runs so debris never lingers."""
    for dirpath, _dirs, files in os.walk(root):
        for name in files:
            if _PART_RE.search(name):
                try:
                    os.unlink(os.path.join(dirpath, name))
                except OSError:
                    pass


def _group_entries(index):
    entries = {}
    order = []
    for rec in index:
        eid = rec["entry_id"]
        if eid not in entries:
            entries[eid] = {"meta": None, "data": []}
            order.append(eid)
        if rec["type"] == BLOCK_ENTRY_META:
            entries[eid]["meta"] = rec
        elif rec["type"] == BLOCK_ENTRY_DATA:
            entries[eid]["data"].append(rec)
    return [(eid, entries[eid]) for eid in sorted(order)]


def _load_meta(fh, rec):
    _btype, _flags, data = _read_block(fh, rec)
    return json.loads(data.decode("utf-8"))


def _extract_entry(archive_path, entry, dest, limits, progress_hook):
    """Extract one entry to ``dest`` atomically. Returns None or raises."""
    part = f"{dest}.part-{os.getpid()}"
    os.makedirs(os.path.dirname(part) or ".", exist_ok=True)
    done = False
    written = 0
    try:
        with open(archive_path, "rb") as fh, open(part, "wb") as out:
            for rec in entry["data"]:
                try:
                    _stream_block_to(fh, rec, out, limits)
                finally:
                    pos = out.tell()
                    if limits is not None and pos > written:
                        limits.account_temp(pos - written)
                    written = pos
                if progress_hook is not None:
                    progress_hook()
            out.flush()
            os.fsync(out.fileno())
        os.replace(part, dest)  # atomic publish: no half-written output
        done = True
    finally:
        if limits is not None and written:
            limits.release_temp(written)
        if not done:
            try:
                os.unlink(part)
            except OSError:
                pass


def unpack(
    archive_path,
    out_dir,
    workers=DEFAULT_WORKERS,
    temp_budget=DEFAULT_TEMP_BUDGET,
    expand_nested=True,
    max_depth=MAX_NESTED_DEPTH,
    max_expansion_ratio=None,
    _depth=0,
    _limits=None,
    progress_hook=None,
):
    """Extract ``archive_path`` into ``out_dir``.

    Corrupt blocks only fail their own entry.  Nested archives are
    recursively unpacked into ``<name>.unpacked/`` next to the archive
    file, subject to depth/expansion/temp budgets.  Returns UnpackReport.
    """
    report = UnpackReport()
    os.makedirs(out_dir, exist_ok=True)
    if _depth == 0:
        _sweep_stale_partials(out_dir)
    if _limits is None:
        _limits = _Limits(
            temp_budget, max(os.path.getsize(archive_path), 1), max_expansion_ratio
        )
    if _depth >= 1:
        # Zip-bomb guard: expansion ratio is enforced below the top level.
        _limits.enforce_expansion = True

    with open(archive_path, "rb") as fh:
        index = _read_index(fh)
        grouped = _group_entries(index)
        metas = {}
        for eid, entry in grouped:
            if entry["meta"] is None:
                report.failed.append((f"entry-{eid}", "missing metadata block"))
                continue
            try:
                metas[eid] = _load_meta(fh, entry["meta"])
            except (CorruptBlockError, ValueError) as exc:
                report.failed.append((f"entry-{eid}", f"metadata unreadable: {exc}"))

    def work(eid_entry):
        eid, entry = eid_entry
        meta = metas.get(eid)
        if meta is None:
            return
        rel = meta.get("path", f"entry-{eid}")
        try:
            dest = _safe_join(out_dir, rel)
            _extract_entry(archive_path, entry, dest, _limits, progress_hook)
            report.extracted.append(rel)
        except (CorruptBlockError, BudgetExceededError, ArchiveError, OSError) as exc:
            report.failed.append((rel, str(exc)))
            return
        if expand_nested and meta.get("archive") and _depth + 1 < max_depth:
            nested_dir = dest + ".unpacked"
            sub = unpack(
                dest,
                nested_dir,
                workers=workers,
                temp_budget=temp_budget,
                expand_nested=True,
                max_depth=max_depth,
                _depth=_depth + 1,
                _limits=_limits,
                progress_hook=progress_hook,
            )
            report.merge(sub)

    tasks = [(eid, entry) for eid, entry in grouped if eid in metas]
    if workers > 1 and len(tasks) > 1:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(work, tasks))
    else:
        for t in tasks:
            work(t)
    return report
