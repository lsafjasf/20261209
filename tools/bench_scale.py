#!/usr/bin/env python3
"""Scale and resource benchmark for convtool.

Generates a deterministic JSONL file of the requested size, then measures:

* JSONL -> RCF conversion time and the converter process peak RSS
  (read from convtool's own --report);
* a reference streaming JSONL -> JSONL normalization baseline (line-wise
  json parse + compact dump, same atomic stage protocol) for the
  "time <= 120% of baseline / throughput may be 15% slower" contract;
* RCF size ratio and the maximum on-disk staging size observed while the
  converter runs (the staging file is the output being materialized; the
  only extra scratch is the tiny lock);
* optionally the RCF -> JSONL decode direction and a full lossless verify.

Examples:

    python3 tools/bench_scale.py --size-mb 256
    python3 tools/bench_scale.py --size-gb 10 --out-dir bench-out

The 10 GB run is the exact scale named in the task contract; smaller runs
give the same per-record resource behavior because the pipeline is streaming.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import subprocess
import sys
import threading
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)


def generate_source(path: str, target_mb: int) -> int:
    target = target_mb * 1024 * 1024
    written = 0
    i = 0
    with open(path, "w", encoding="utf-8") as handle:
        while written < target:
            record = {
                "id": i,
                "tenant": f"tenant-{i % 256}",
                "name": f"user-{i:012d}",
                "region": ("cn-east", "cn-north", "us-west", "eu-central")[i % 4],
                "null_field": None if i % 7 == 0 else f"value-{i}",
                "count": i % 1_000_000,
                "ratio": (i % 997) / 3.0,
                "active": i % 2 == 0,
                "tags": [f"tag-{j % 17}" for j in range(6)],
                "x-vendor-ext": {
                    "vendor": "acme",
                    "seq": i,
                    "meta": {"k": f"v-{i}", "flags": [True, False, None]},
                    "pad": "p" * 96,
                },
                "blob": "z" * 220,
            }
            line = json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n"
            data = line.encode("ascii")
            handle.write(line)
            written += len(data)
            i += 1
    return written


class StageSampler(threading.Thread):
    """Poll the staging file size and record its maximum."""

    def __init__(self, stage_path: str) -> None:
        super().__init__(daemon=True)
        self.stage_path = stage_path
        self.max_bytes = 0
        self._stop = threading.Event()

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                size = os.path.getsize(self.stage_path)
                if size > self.max_bytes:
                    self.max_bytes = size
            except OSError:
                pass
            self._stop.wait(0.02)

    def stop(self) -> int:
        self._stop.set()
        self.join(timeout=2)
        try:
            size = os.path.getsize(self.stage_path)
            self.max_bytes = max(self.max_bytes, size)
        except OSError:
            pass
        return self.max_bytes


BASELINE_CODE = r"""
import json, os, resource, sys, time
src, dst = sys.argv[1], sys.argv[2]
stage = dst + '.convstage'
started = time.perf_counter()
n = 0
with open(src, 'rb') as inf, open(stage, 'wb', buffering=1 << 20) as out:
    for raw in inf:
        if not raw.strip():
            continue
        rec = json.loads(raw)
        out.write((json.dumps(rec, ensure_ascii=True, separators=(',', ':')) + '\n').encode('ascii'))
        n += 1
    out.flush()
    os.fsync(out.fileno())
os.replace(stage, dst)
print(json.dumps({'records': n, 'elapsed_s': time.perf_counter() - started,
                  'peak_rss_kb': resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}))
"""


def run_baseline(src: str, dst: str) -> dict:
    started = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-c", BASELINE_CODE, src, dst],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=3600,
    )
    wall = time.perf_counter() - started
    if proc.returncode != 0:
        raise RuntimeError(f"baseline failed: {proc.stderr}")
    stats = json.loads(proc.stdout.strip().splitlines()[-1])
    stats["wall_s"] = wall
    stats["output_bytes"] = os.path.getsize(dst)
    return stats


def run_convert(src: str, dst: str, chunk_mib: float, compress: str, report_path: str) -> dict:
    cmd = [
        sys.executable, "-m", "convtool", "convert", src, dst,
        "--chunk-mib", str(chunk_mib), "--compress", compress,
        "--report", report_path,
    ]
    sampler = StageSampler(dst + ".convstage")
    started = time.perf_counter()
    sampler.start()
    proc = subprocess.run(
        cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=3600
    )
    wall = time.perf_counter() - started
    max_stage = sampler.stop()
    if proc.returncode != 0:
        raise RuntimeError(f"conversion failed: {proc.stderr}\n{proc.stdout}")
    with open(report_path, encoding="utf-8") as handle:
        stats = json.load(handle)
    stats["wall_s"] = wall
    stats["max_stage_bytes"] = max_stage
    stats["output_bytes"] = os.path.getsize(dst)
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size-mb", type=int, default=256)
    parser.add_argument("--size-gb", type=float, default=0)
    parser.add_argument("--out-dir", default=os.path.join(REPO_ROOT, "bench-out"))
    parser.add_argument("--chunk-mib", type=float, default=4.0)
    parser.add_argument("--compress", choices=("zlib", "none"), default="zlib")
    parser.add_argument("--roundtrip", action="store_true", help="also decode + verify")
    parser.add_argument("--keep", action="store_true", help="keep large generated files")
    args = parser.parse_args(argv)

    size_mb = args.size_mb + int(args.size_gb * 1024)
    os.makedirs(args.out_dir, exist_ok=True)
    src = os.path.join(args.out_dir, f"source-{size_mb}mb.jsonl")
    rcf = os.path.join(args.out_dir, f"source-{size_mb}mb.rcf")
    baseline = os.path.join(args.out_dir, f"baseline-{size_mb}mb.jsonl")
    back = os.path.join(args.out_dir, f"back-{size_mb}mb.jsonl")

    print(f"[bench] generating {size_mb} MiB JSONL -> {src}", flush=True)
    gen_started = time.perf_counter()
    src_bytes = generate_source(src, size_mb)
    gen_s = time.perf_counter() - gen_started
    print(f"[bench] source {src_bytes / 1e6:.1f} MB in {gen_s:.1f}s", flush=True)

    print("[bench] running baseline JSONL->JSONL normalize ...", flush=True)
    base_stats = run_baseline(src, baseline)
    base_tp = src_bytes / base_stats["elapsed_s"] / 1e6
    print(
        f"[bench] baseline: {base_stats['records']} records, "
        f"{base_stats['elapsed_s']:.2f}s, {base_tp:.1f} MB/s, "
        f"peak RSS {base_stats['peak_rss_kb'] / 1024:.1f} MiB",
        flush=True,
    )

    print("[bench] running convtool JSONL->RCF ...", flush=True)
    report_path = os.path.join(args.out_dir, f"rcf-report-{size_mb}mb.json")
    conv = run_convert(src, rcf, args.chunk_mib, args.compress, report_path)
    conv_tp = src_bytes / conv["elapsed_s"] / 1e6
    time_ratio = conv["elapsed_s"] / base_stats["elapsed_s"]
    stage_ratio = conv["max_stage_bytes"] / src_bytes
    rcf_ratio = conv["output_bytes"] / src_bytes
    print(
        f"[bench] rcf: {conv['records']} records, {conv['chunks']} chunks, "
        f"elapsed {conv['elapsed_s']:.2f}s (wall {conv['wall_s']:.2f}s), "
        f"{conv_tp:.1f} MB/s, peak RSS {conv['peak_rss_kb'] / 1024:.1f} MiB",
        flush=True,
    )
    print(
        f"[bench] size: rcf/source={rcf_ratio:.3f} "
        f"max_stage/source={stage_ratio:.3f}; "
        f"time ratio vs baseline={time_ratio:.3f} (cap 1.20); "
        f"throughput ratio={base_stats['elapsed_s'] / conv['elapsed_s']:.3f} "
        f"(allowed slowdown 0.85)",
        flush=True,
    )

    verify_ok = None
    if args.roundtrip:
        print("[bench] running RCF->JSONL + lossless verify ...", flush=True)
        back_report = os.path.join(args.out_dir, f"back-report-{size_mb}mb.json")
        back_proc = subprocess.run(
            [sys.executable, "-m", "convtool", "convert", rcf, back,
             "--report", back_report],
            cwd=REPO_ROOT, capture_output=True, text=True, timeout=3600,
        )
        if back_proc.returncode != 0:
            raise RuntimeError(f"reverse failed: {back_proc.stderr}")
        from convtool.convert import verify_lossless

        result = verify_lossless(src, rcf)
        verify_ok = result.ok
        print(f"[bench] lossless verify: {verify_ok} ({result.jsonl_records} records)", flush=True)

    summary = {
        "size_mb": size_mb,
        "source_bytes": src_bytes,
        "generation_s": round(gen_s, 3),
        "baseline": {
            "records": base_stats["records"],
            "elapsed_s": round(base_stats["elapsed_s"], 3),
            "throughput_mb_s": round(base_tp, 2),
            "peak_rss_mib": round(base_stats["peak_rss_kb"] / 1024, 1),
            "output_bytes": base_stats["output_bytes"],
        },
        "convtool_jsonl_to_rcf": {
            "records": conv["records"],
            "chunks": conv["chunks"],
            "elapsed_s": round(conv["elapsed_s"], 3),
            "wall_s": round(conv["wall_s"], 3),
            "throughput_mb_s": round(conv_tp, 2),
            "peak_rss_mib": round(conv["peak_rss_kb"] / 1024, 1),
            "output_bytes": conv["output_bytes"],
            "rcf_to_source_ratio": round(rcf_ratio, 4),
            "max_stage_bytes": conv["max_stage_bytes"],
            "max_stage_to_source_ratio": round(stage_ratio, 4),
            "time_ratio_vs_baseline": round(time_ratio, 4),
            "throughput_ratio_vs_baseline": round(
                base_stats["elapsed_s"] / conv["elapsed_s"], 4
            ),
            "within_memory_cap_512mib": conv["peak_rss_kb"] < 512 * 1024,
            "within_time_cap_120pct": time_ratio <= 1.20,
            "within_temp_cap_20pct": stage_ratio <= 0.20,
        },
        "lossless_verify_ok": verify_ok,
        "compress": args.compress,
        "chunk_mib": args.chunk_mib,
    }
    result_path = os.path.join(args.out_dir, f"bench-result-{size_mb}mb.json")
    with open(result_path, "w", encoding="utf-8") as handle:
        json.dump(summary, handle, ensure_ascii=False, indent=2)
    print(f"[bench] wrote {result_path}", flush=True)

    if not args.keep:
        for path in (src, rcf, baseline, back):
            try:
                os.remove(path)
            except OSError:
                pass
        for report in (report_path,):
            try:
                os.remove(report)
            except OSError:
                pass
        back_report = os.path.join(args.out_dir, f"back-report-{size_mb}mb.json")
        try:
            os.remove(back_report)
        except OSError:
            pass
        try:
            shutil.rmtree(os.path.join(args.out_dir, "__pycache__"), ignore_errors=True)
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
