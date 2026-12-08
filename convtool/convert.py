"""High-level lossless conversion, crash reconciliation and verification.

Memory discipline: every path is streaming.  Source JSONL is read line by
line; RCF chunk payloads are bounded by ``chunk_target`` (default 4 MiB of
encoded records) plus one decompressed chunk.  No whole input file or record
set is ever materialized.
"""

from __future__ import annotations

import json
import os
import resource
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Iterator

from . import rcf
from .jsonl import dumps_record, is_blank, iter_lines, parse_record, stat_ns
from .model import LosslessError, decode_records, encode_value, same_value
from .rcf import ConversionBusy  # re-exported for callers

__all__ = [
    "ConversionReport",
    "VerifyResult",
    "RcfCorrupt",
    "convert_jsonl_to_rcf",
    "convert_rcf_to_jsonl",
    "verify_lossless",
    "recover_directory",
    "iter_rcf_records",
    "ConversionBusy",
]

DEFAULT_CHUNK_BYTES = 4 * 1024 * 1024


class RcfCorrupt(LosslessError):
    """An RCF stream failed framing/CRC validation."""


def peak_rss_kb() -> int | None:
    try:
        return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    except (AttributeError, OSError):
        return None


@dataclass
class ConversionReport:
    direction: str
    input_path: str
    output_path: str
    records: int = 0
    chunks: int = 0
    input_bytes: int = 0
    output_bytes: int = 0
    elapsed_s: float = 0.0
    peak_rss_kb: int | None = None
    recovery: str = "fresh"
    compression: str = "zlib"
    chunk_target: int = DEFAULT_CHUNK_BYTES

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class VerifyResult:
    ok: bool
    jsonl_records: int = 0
    rcf_records: int = 0
    chunks: int = 0
    jsonl_bytes: int = 0
    rcf_bytes: int = 0
    mismatches: list[dict[str, Any]] = field(default_factory=list)
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _header_matches(
    header: dict[str, Any] | None,
    *,
    source_real: str,
    source_size: int,
    source_mtime_ns: int,
    chunk_target: int,
    compression: str,
) -> bool:
    if not isinstance(header, dict):
        return False
    return (
        header.get("fmt") == "rcf"
        and header.get("ver") == rcf.VERSION
        and header.get("codec") == "jsonl-tagged-v1"
        and header.get("source_real") == source_real
        and header.get("source_size") == source_size
        and header.get("source_mtime_ns") == source_mtime_ns
        and int(header.get("chunk_target", -1)) == chunk_target
        and header.get("compression") == compression
    )


def _report_from_scan(
    *,
    direction: str,
    src: str,
    dst: str,
    scan: rcf.RcfScan,
    recovery: str,
    started: float,
    compression: str,
    chunk_target: int,
) -> ConversionReport:
    end = [f for f in scan.frames if f.kind == rcf.KIND_END]
    records = end[0].total_records if end else sum(
        f.record_count for f in scan.data_frames
    )
    chunks = len(scan.data_frames)
    return ConversionReport(
        direction=direction,
        input_path=src,
        output_path=dst,
        records=records,
        chunks=chunks,
        input_bytes=os.path.getsize(src) if os.path.exists(src) else 0,
        output_bytes=os.path.getsize(dst),
        elapsed_s=time.perf_counter() - started,
        peak_rss_kb=peak_rss_kb(),
        recovery=recovery,
        compression=compression,
        chunk_target=chunk_target,
    )


def convert_jsonl_to_rcf(
    src: str,
    dst: str,
    *,
    chunk_target: int = DEFAULT_CHUNK_BYTES,
    compression: str = "zlib",
    meta: dict[str, Any] | None = None,
    extensions: list[dict[str, Any]] | None = None,
    force: bool = False,
    fault_after_frame: int | None = None,
    fault_after_end: bool = False,
) -> ConversionReport:
    """Convert a streaming JSONL file to an RCF container.

    Crash protocol: output is built at ``dst + '.convstage'`` with
    checksummed chunk frames and byte-accurate source offsets, then atomically
    renamed to ``dst``.  A live incompatible/partial stage is reconciled on
    entry: intact frames are resumed from the last boundary; a complete stage
    is published; anything unusable is discarded and rebuilt.
    """
    if chunk_target < 1:
        raise LosslessError("chunk_target must be a positive byte count")
    if compression not in ("none", "zlib"):
        raise LosslessError(f"unsupported compression {compression!r}")

    started = time.perf_counter()
    src_real = os.path.realpath(src)
    src_size, src_mtime_ns = stat_ns(src_real)
    stage_path = rcf.stage_path_for(dst)

    lock = rcf.StageLock(dst).acquire()
    sf: Any = None
    try:
        # Fast idempotent path: a complete, matching published output.
        if not force and os.path.exists(dst):
            existing = rcf.scan_rcf(dst)
            if (
                existing.complete
                and existing.totals_consistent()
                and _header_matches(
                    existing.header,
                    source_real=src_real,
                    source_size=src_size,
                    source_mtime_ns=src_mtime_ns,
                    chunk_target=chunk_target,
                    compression=compression,
                )
            ):
                return _report_from_scan(
                    direction="jsonl->rcf",
                    src=src,
                    dst=dst,
                    scan=existing,
                    recovery="already-complete",
                    started=started,
                    compression=compression,
                    chunk_target=chunk_target,
                )

        recovery = "fresh"
        resume_offset = 0
        next_index = 0
        records_total = 0
        header_crc = 0
        scan = rcf.scan_rcf(stage_path) if os.path.exists(stage_path) else None

        if scan is not None and scan.header_ok and scan.header is not None:
            compatible = _header_matches(
                scan.header,
                source_real=src_real,
                source_size=src_size,
                source_mtime_ns=src_mtime_ns,
                chunk_target=chunk_target,
                compression=compression,
            )
            if scan.complete and scan.totals_consistent() and compatible:
                # Everything is durable; only the atomic publish is missing.
                rcf.publish_stage(stage_path, dst)
                return _report_from_scan(
                    direction="jsonl->rcf",
                    src=src,
                    dst=dst,
                    scan=scan,
                    recovery="recovered-complete",
                    started=started,
                    compression=compression,
                    chunk_target=chunk_target,
                )
            if compatible:
                recovery = "resumed"
                resume_offset = scan.last_input_end
                next_index = scan.next_index
                records_total = sum(
                    frame.record_count for frame in scan.data_frames
                )
                header_crc = scan.header_crc
                sf = open(stage_path, "r+b")
                sf.truncate(scan.good_end)
                sf.seek(0, os.SEEK_END)
            else:
                rcf.remove_artifact(stage_path)
                scan = None
        elif scan is not None and (not scan.magic_ok or not scan.header_ok):
            rcf.remove_artifact(stage_path)
            scan = None

        if sf is None:
            header = rcf.make_header(
                source_arg=src,
                source_real=src_real,
                source_size=src_size,
                source_mtime_ns=src_mtime_ns,
                chunk_target=chunk_target,
                compression=compression,
                meta=meta,
                extensions=extensions or [],
            )
            sf = open(stage_path, "wb")
            header_crc = rcf.write_new_stage_prefix(sf, header)

        encoded = bytearray()
        chunk_records = 0
        # Each frame records a contiguous source byte span.  span_start is
        # carried across emissions so blank lines between records are covered
        # by exactly one frame's [input_start, input_end) and consecutive
        # frames tile the source without gaps.
        span_start = resume_offset
        chunk_end = resume_offset
        chunks_written = next_index
        line_number = 0

        with open(src_real, "rb") as source:
            if resume_offset:
                source.seek(resume_offset)
            offset = resume_offset
            for raw_line in source:
                line_number += 1
                line_end = offset + len(raw_line)
                offset = line_end
                if is_blank(raw_line):
                    chunk_end = line_end
                    continue
                record = parse_record(raw_line, line_number, offset)
                encode_value(record, encoded)
                chunk_records += 1
                records_total += 1
                chunk_end = line_end

                if len(encoded) >= chunk_target:
                    frame_index = chunks_written
                    payload, comp_tag = rcf.compress_payload(
                        encoded, compression
                    )
                    body = rcf.build_data_body(
                        index=frame_index,
                        input_start=span_start,
                        input_end=chunk_end,
                        record_count=chunk_records,
                        compression=comp_tag,
                        payload=payload,
                    )
                    rcf.write_frame(sf, body)
                    chunks_written += 1
                    encoded = bytearray()
                    chunk_records = 0
                    span_start = chunk_end
                    if (
                        fault_after_frame is not None
                        and fault_after_frame == frame_index
                    ):
                        # Deterministic crash seam: hard exit without cleanup,
                        # exactly like SIGKILL after the frame reached disk.
                        os._exit(137)

        if encoded:
            frame_index = chunks_written
            payload, comp_tag = rcf.compress_payload(encoded, compression)
            body = rcf.build_data_body(
                index=frame_index,
                input_start=span_start,
                input_end=chunk_end,
                record_count=chunk_records,
                compression=comp_tag,
                payload=payload,
            )
            rcf.write_frame(sf, body)
            chunks_written += 1
            if fault_after_frame is not None and fault_after_frame == frame_index:
                os._exit(137)

        end_body = rcf.build_end_body(records_total, chunks_written, header_crc)
        rcf.write_frame(sf, end_body)
        sf.flush()
        os.fsync(sf.fileno())
        if fault_after_end:
            # Crash after the complete container is durable but before the
            # atomic rename: reconciliation must publish the stage as-is.
            os._exit(137)
        sf.close()
        sf = None

        rcf.publish_stage(stage_path, dst)
        return ConversionReport(
            direction="jsonl->rcf",
            input_path=src,
            output_path=dst,
            records=records_total,
            chunks=chunks_written,
            input_bytes=src_size,
            output_bytes=os.path.getsize(dst),
            elapsed_s=time.perf_counter() - started,
            peak_rss_kb=peak_rss_kb(),
            recovery=recovery,
            compression=compression,
            chunk_target=chunk_target,
        )
    except Exception:
        if sf is not None:
            try:
                sf.close()
            except OSError:
                pass
        # A handled failure (malformed source, codec/IO error) must not leave
        # a half product behind.  Hard crashes (os._exit / SIGKILL) bypass
        # this block entirely and leave a checksummed, resumable stage.
        rcf.remove_artifact(stage_path)
        raise
    finally:
        lock.release()


def iter_rcf_frames(path: str) -> Iterator[tuple[dict[str, Any], rcf.FrameInfo]]:
    """Stream validated data frames from a published RCF file.

    Yields ``(header, frame)`` with the frame payload retained only for the
    current chunk.  Raises ``RcfCorrupt`` on framing/CRC problems or a
    missing End frame.
    """
    with open(path, "rb") as f:
        if f.read(len(rcf.PREFIX)) != rcf.PREFIX:
            raise RcfCorrupt(f"{path}: bad RCF magic/version")
        header_frame = rcf._read_frame(f)
        if header_frame is None or not header_frame.crc_ok:
            raise RcfCorrupt(f"{path}: unreadable header frame")
        try:
            header = json.loads(header_frame.body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RcfCorrupt(f"{path}: invalid header JSON: {exc}") from exc
        header_crc = rcf.crc32_bytes(header_frame.body)

        while True:
            frame_read = rcf._read_frame(f)
            if frame_read is None:
                raise RcfCorrupt(f"{path}: stream ended without an End frame")
            if not frame_read.crc_ok:
                raise RcfCorrupt(
                    f"{path}: CRC mismatch in frame at offset {frame_read.start}"
                )
            try:
                info = rcf.parse_frame_body(frame_read.body)
            except LosslessError as exc:
                raise RcfCorrupt(f"{path}: {exc}") from exc
            if info.kind == rcf.KIND_END:
                if info.header_crc != header_crc:
                    raise RcfCorrupt(f"{path}: End frame header CRC mismatch")
                return
            yield header, info


def iter_rcf_records(path: str) -> Iterator[Any]:
    """Yield every record from an RCF file in stored order."""
    for _header, frame in iter_rcf_frames(path):
        payload = rcf.decompress_payload(frame.payload, frame.compression)
        yield from decode_records(payload, frame.record_count)


def convert_rcf_to_jsonl(src: str, dst: str, *, force: bool = False) -> ConversionReport:
    """Convert an RCF container back to streaming JSONL (atomic publish)."""
    # The reverse direction always rebuilds its stage from the validated
    # RCF stream; ``force`` is accepted for API/CLI symmetry.
    del force
    started = time.perf_counter()
    src_size = os.path.getsize(src)
    stage_path = rcf.stage_path_for(dst)

    lock = rcf.StageLock(dst).acquire()
    out: Any = None
    records = 0
    chunks = 0
    try:
        out = open(stage_path, "wb", buffering=1 << 20)
        for _header, frame in iter_rcf_frames(src):
            chunks += 1
            payload = rcf.decompress_payload(frame.payload, frame.compression)
            for record in decode_records(payload, frame.record_count):
                out.write(dumps_record(record))
                records += 1
        out.flush()
        os.fsync(out.fileno())
        out.close()
        out = None
        rcf.publish_stage(stage_path, dst)
        return ConversionReport(
            direction="rcf->jsonl",
            input_path=src,
            output_path=dst,
            records=records,
            chunks=chunks,
            input_bytes=src_size,
            output_bytes=os.path.getsize(dst),
            elapsed_s=time.perf_counter() - started,
            peak_rss_kb=peak_rss_kb(),
            recovery="fresh",
            compression="n/a",
            chunk_target=0,
        )
    except Exception:
        if out is not None:
            try:
                out.close()
            except OSError:
                pass
        rcf.remove_artifact(stage_path)
        raise
    finally:
        lock.release()


def _iter_jsonl_records(path: str) -> Iterator[tuple[int, Any]]:
    with open(path, "rb") as source:
        line_number = 0
        for offset, raw_line in iter_lines(source, 0):
            line_number += 1
            if is_blank(raw_line):
                continue
            yield line_number, parse_record(raw_line, line_number, offset)


def verify_lossless(
    jsonl_path: str,
    rcf_path: str,
    *,
    max_mismatches: int = 10,
) -> VerifyResult:
    """Compare a JSONL source against an RCF output with type-strict equality.

    Every RCF frame is CRC-validated while streaming; records are compared
    pairwise in order.  Value mismatches are reported in the result; structural
    corruption raises ``RcfCorrupt`` / ``JsonlFormatError``.
    """
    result = VerifyResult(
        ok=False,
        jsonl_bytes=os.path.getsize(jsonl_path),
        rcf_bytes=os.path.getsize(rcf_path),
    )
    jsonl_stream = _iter_jsonl_records(jsonl_path)
    rcf_stream = iter_rcf_records(rcf_path)

    index = 0
    while True:
        try:
            line_no, json_record = next(jsonl_stream)
            j_present = True
        except StopIteration:
            line_no, json_record, j_present = -1, None, False
        try:
            rcf_record = next(rcf_stream)
            r_present = True
        except StopIteration:
            rcf_record, r_present = None, False

        if not j_present and not r_present:
            break
        index += 1
        if j_present:
            result.jsonl_records += 1
        if r_present:
            result.rcf_records += 1

        if not j_present or not r_present:
            if len(result.mismatches) < max_mismatches:
                result.mismatches.append(
                    {
                        "index": index,
                        "jsonl_line": line_no,
                        "kind": "count",
                        "detail": "record present on only one side",
                    }
                )
            continue

        if not same_value(json_record, rcf_record) and len(result.mismatches) < max_mismatches:
            result.mismatches.append(
                {
                    "index": index,
                    "jsonl_line": line_no,
                    "kind": "value/type",
                    "jsonl": _preview(json_record),
                    "rcf": _preview(rcf_record),
                }
            )

    scan = rcf.scan_rcf(rcf_path)
    result.chunks = len(scan.data_frames)
    result.ok = (
        not result.mismatches
        and result.jsonl_records == result.rcf_records
    )
    return result


def _preview(value: Any, limit: int = 200) -> str:
    try:
        text = json.dumps(value, ensure_ascii=True, default=str)
    except (TypeError, ValueError):
        text = repr(value)
    return text if len(text) <= limit else text[:limit] + "..."


def _stale_lock_is_free(lock_path: str) -> bool:
    """True when no live process holds the advisory lock."""
    import fcntl

    try:
        fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    except OSError:
        return False
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return False
        return True
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(fd)


def recover_directory(directory: str, *, purge: bool = False) -> list[dict[str, str]]:
    """Reconcile every ``*.convstage`` artifact in ``directory``.

    Complete RCF stages are published; incomplete compatible RCF stages are
    resumed through the normal converter; non-RCF (reverse-direction) stages
    and ``--purge`` targets are removed.  Free stale lock files are removed.
    """
    actions: list[dict[str, str]] = []
    for name in sorted(os.listdir(directory)):
        if not name.endswith(rcf.STAGE_SUFFIX):
            continue
        stage_path = os.path.join(directory, name)
        final_path = stage_path[: -len(rcf.STAGE_SUFFIX)]
        lock_path = rcf.lock_path_for(final_path)

        if purge:
            rcf.remove_artifact(stage_path)
            rcf.remove_artifact(lock_path)
            actions.append({"artifact": name, "action": "purged"})
            continue

        scan = rcf.scan_rcf(stage_path)
        header = scan.header if scan.header_ok else None
        if scan.header_ok and isinstance(header, dict) and header.get("fmt") == "rcf":
            if scan.complete and scan.totals_consistent():
                rcf.publish_stage(stage_path, final_path)
                actions.append(
                    {"artifact": name, "action": "published-complete", "output": final_path}
                )
                continue
            source = header.get("source_real") or header.get("source_path")
            if source and os.path.exists(source):
                try:
                    report = convert_jsonl_to_rcf(
                        source,
                        final_path,
                        chunk_target=int(header.get("chunk_target", DEFAULT_CHUNK_BYTES)),
                        compression=str(header.get("compression", "zlib")),
                    )
                    actions.append(
                        {
                            "artifact": name,
                            "action": report.recovery,
                            "output": final_path,
                            "records": str(report.records),
                        }
                    )
                except Exception as exc:  # keep sweeping other artifacts
                    actions.append(
                        {"artifact": name, "action": "failed", "error": str(exc)}
                    )
            else:
                actions.append(
                    {
                        "artifact": name,
                        "action": "cannot-resume",
                        "error": f"source missing: {source}",
                    }
                )
        else:
            rcf.remove_artifact(stage_path)
            rcf.remove_artifact(lock_path)
            actions.append({"artifact": name, "action": "removed-unresumable"})

    for name in sorted(os.listdir(directory)):
        if not name.endswith(rcf.LOCK_SUFFIX):
            continue
        lock_path = os.path.join(directory, name)
        if _stale_lock_is_free(lock_path):
            rcf.remove_artifact(lock_path)
            actions.append({"artifact": name, "action": "removed-stale-lock"})

    return actions
