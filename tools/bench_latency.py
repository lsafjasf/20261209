#!/usr/bin/env python3
"""多进程领取尾延迟基准（真实部署形态：每进程独立连接）。

先预填任务，再启动 N 个进程并发 claim 直到队列耗尽，汇总各进程
测得的领取延迟分布，断言 p99 不超过预算（默认 80 ms）。
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from fencework.store import Store


def bench_worker(db_path: str, worker_id: int, out_path: str) -> None:
    store = Store(db_path)
    latencies: list[float] = []
    while True:
        begin = time.perf_counter()
        lease = store.claim(f"proc-{worker_id}", 60_000)
        latencies.append((time.perf_counter() - begin) * 1000.0)
        if lease is None:
            break
        store.complete(lease.task_id, lease.epoch)
    with open(out_path, "w", encoding="utf-8") as handle:
        handle.write(",".join(f"{value:.4f}" for value in latencies))
    store.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, default=4000)
    parser.add_argument("--processes", type=int, default=8)
    parser.add_argument("--budget-ms", type=float, default=80.0)
    args = parser.parse_args()

    data_dir = tempfile.mkdtemp(prefix="fencework-lat-")
    db_path = os.path.join(data_dir, "fw.db")
    store = Store(db_path)
    for idx in range(args.tasks):
        store.enqueue(f"t{idx:07d}", b"x")
    store.close()

    out_paths = [os.path.join(data_dir, f"r{idx}.csv") for idx in range(args.processes)]
    procs = [
        mp.get_context("fork").Process(
            target=bench_worker, args=(db_path, idx, out_paths[idx])
        )
        for idx in range(args.processes)
    ]
    started = time.perf_counter()
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=120)
    elapsed = time.perf_counter() - started

    latencies: list[float] = []
    for path in out_paths:
        with open(path, encoding="utf-8") as handle:
            content = handle.read()
        if content:
            latencies.extend(float(value) for value in content.split(","))
    latencies.sort()

    def pct(quantile: float) -> float:
        return latencies[min(len(latencies) - 1, int(len(latencies) * quantile))]

    result = {
        "processes": args.processes,
        "claims": len(latencies),
        "elapsed_s": round(elapsed, 3),
        "p50_ms": round(pct(0.50), 3),
        "p95_ms": round(pct(0.95), 3),
        "p99_ms": round(pct(0.99), 3),
        "max_ms": round(latencies[-1], 3),
        "over_budget": sum(1 for value in latencies if value > args.budget_ms),
        "budget_ms": args.budget_ms,
        "pass": pct(0.99) <= args.budget_ms,
    }
    print(json.dumps(result, indent=2))
    return 0 if result["pass"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
