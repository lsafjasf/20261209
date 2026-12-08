#!/usr/bin/env python3
"""Stress benchmark for concurrent compaction and foreground point reads."""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import tempfile
import threading
import time

from mergekv import MergeStore, StoreConfig


def build_segments(store, segments, keys, value_bytes):
    expected = {}
    filler = b"z" * max(0, value_bytes - 16)
    for segment in range(segments):
        for i in range(keys):
            key = f"k{(i * 31 + segment) % keys:05d}".encode()
            value = f"{segment}:{i}".encode() + filler
            store.put(key, value)
            expected[key] = value
        store.flush()
    return expected


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(len(ordered) * fraction))
    return ordered[index]


def run(args):
    root = args.dir or tempfile.mkdtemp(prefix="mergekv-bench-")
    own_dir = args.dir is None
    config = StoreConfig(
        memtable_flush_bytes=args.memtable_bytes,
        temp_budget_bytes=args.temp_budget,
        max_parallel_merges=args.workers,
        max_merge_fan_in=args.fan_in,
        target_segment_bytes=args.target_segment_bytes,
        force_merge_segments=args.force_merge_segments,
        enable_background_compaction=False,
        compaction_interval=0.002,
        merge_yield_bytes=args.yield_bytes,
        merge_yield_seconds=args.yield_seconds,
    )
    store = MergeStore(root, config)
    start = time.perf_counter()
    expected = build_segments(store, args.segments, args.keys, args.value_bytes)
    build_seconds = time.perf_counter() - start

    latencies = []
    errors = []
    reads = [0]
    stop_readers = threading.Event()
    merge_done = threading.Event()

    def read_loop(seed):
        rng = random.Random(seed)
        while not stop_readers.is_set():
            key = f"k{rng.randrange(args.keys):05d}".encode()
            begin = time.perf_counter()
            try:
                store.get(key)
            except Exception as exc:
                errors.append(repr(exc))
            latencies.append((time.perf_counter() - begin) * 1000.0)
            reads[0] += 1
            if args.read_pause:
                time.sleep(args.read_pause)

    def merge_loop():
        while True:
            task = store._reserve_compaction_task()
            if task is None:
                break
            try:
                store._run_compaction(task, raise_errors=True)
            except Exception as exc:
                errors.append(repr(exc))
                break
        merge_done.set()

    readers = [
        threading.Thread(target=read_loop, args=(index,))
        for index in range(args.readers)
    ]
    mergers = [
        threading.Thread(target=merge_loop) for _ in range(args.workers)
    ]
    merge_start = time.perf_counter()
    for thread in readers + mergers:
        thread.start()
    deadline = time.monotonic() + args.timeout
    while not merge_done.is_set() and time.monotonic() < deadline:
        time.sleep(0.01)
    merge_seconds = time.perf_counter() - merge_start
    stop_readers.set()
    for thread in readers + mergers:
        thread.join(timeout=10)
    if not merge_done.is_set():
        errors.append("compaction timeout")

    model_errors = 0
    for key, value in expected.items():
        if store.get(key) != value:
            model_errors += 1
    scanned = len(store.scan())
    stats = store.stats()
    result = {
        "root": root,
        "build_seconds": round(build_seconds, 3),
        "merge_seconds": round(merge_seconds, 3),
        "reads": reads[0],
        "errors": len(errors),
        "model_errors": model_errors,
        "scanned_keys": scanned,
        "segments_before": args.segments,
        "segments_after": stats.segments,
        "compactions": stats.compactions,
        "compaction_failures": stats.compaction_failures,
        "temp_peak_bytes": stats.temp_peak_bytes,
        "temp_final_bytes": stats.temp_used_bytes,
        "temp_budget_bytes": config.temp_budget_bytes,
        "p50_ms": round(percentile(latencies, 0.50), 3),
        "p99_ms": round(percentile(latencies, 0.99), 3),
        "max_ms": round(max(latencies, default=0.0), 3),
        "tmp_files": len(os.listdir(os.path.join(root, "tmp"))),
    }
    store.close()
    if own_dir:
        shutil.rmtree(root)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dir")
    parser.add_argument("--segments", type=int, default=16)
    parser.add_argument("--keys", type=int, default=2000)
    parser.add_argument("--value-bytes", type=int, default=256)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readers", type=int, default=4)
    parser.add_argument("--fan-in", type=int, default=8)
    parser.add_argument("--target-segment-bytes", type=int, default=1024)
    parser.add_argument("--force-merge-segments", type=int, default=8)
    parser.add_argument("--memtable-bytes", type=int, default=700 * 1024)
    parser.add_argument("--temp-budget", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--yield-bytes", type=int, default=128 * 1024)
    parser.add_argument("--yield-seconds", type=float, default=0.001)
    parser.add_argument("--read-pause", type=float, default=0.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()
    print(json.dumps(run(args), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

