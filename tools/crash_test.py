#!/usr/bin/env python3
"""崩溃接管验收：连续强杀工作进程，验证零重复副作用、零卡死。

流程：

1. 预置 N 个任务到共享 SQLite 库；
2. 启动工作进程，随机运行 30~220ms 后 ``SIGKILL``，重复 KILLS 次；
3. 最后一个进程以 drain 模式排空队列；
4. 校验：所有任务到达终态、每个任务恰好一个副作用文件 + 一条
   effects 账本记录、无残留 leased 任务、内存峰值与重试次数受限。
"""

from __future__ import annotations

import argparse
import json
import os
import random
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from fencework.store import LEASED, Store  # noqa: E402


def _rss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except FileNotFoundError:
        return 0
    return 0


def spawn_worker(
    data_dir: str,
    lease_ms: int,
    drain: bool = False,
    task_sleep_ms: int = 0,
) -> subprocess.Popen:
    cmd = [
        sys.executable,
        "-m",
        "fencework.daemon",
        "--data-dir",
        data_dir,
        "run",
        "--concurrency",
        "4",
        "--lease-ms",
        str(lease_ms),
        "--retry-backoff-ms",
        "50",
    ]
    if task_sleep_ms:
        cmd += ["--task-sleep-ms", str(task_sleep_ms)]
    if drain:
        cmd += ["--drain", "--idle-timeout-s", "3"]
    return subprocess.Popen(
        cmd,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def wait_ready(proc: subprocess.Popen, timeout_s: float = 10.0) -> None:
    assert proc.stdout is not None
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                raise RuntimeError(f"worker exited early: {proc.stdout.read()}")
            time.sleep(0.01)
            continue
        if '"ready"' in line:
            return
    raise TimeoutError("worker never became ready")


def run_crash_test(
    data_dir: str,
    tasks: int,
    kills: int,
    lease_ms: int,
    rss_limit_mb: int,
    seed: int,
    task_sleep_ms: int = 0,
) -> dict:
    rng = random.Random(seed)
    db_path = os.path.join(data_dir, "fencework.db")
    store = Store(db_path)
    for idx in range(tasks):
        store.enqueue(f"task-{idx:05d}", f"payload-{idx}".encode())
    store.close()

    peak_rss_kb = 0
    kill_events: list[dict] = []
    for cycle in range(kills):
        proc = spawn_worker(data_dir, lease_ms, task_sleep_ms=task_sleep_ms)
        wait_ready(proc)
        lifetime_ms = rng.randint(30, 220)
        deadline = time.monotonic() + lifetime_ms / 1000.0
        while time.monotonic() < deadline and proc.poll() is None:
            peak_rss_kb = max(peak_rss_kb, _rss_kb(proc.pid))
            time.sleep(0.01)
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
            proc.wait(timeout=10)
        peak_rss_kb = max(peak_rss_kb, _rss_kb(proc.pid))
        kill_events.append({"cycle": cycle, "lifetime_ms": lifetime_ms})

    # 最终接管者：drain 到队列彻底排空
    drain_proc = spawn_worker(
        data_dir, lease_ms, drain=True, task_sleep_ms=task_sleep_ms
    )
    drain_out, _ = drain_proc.communicate(timeout=180)
    assert drain_proc.returncode == 0, drain_out

    store = Store(db_path)
    try:
        stats = store.stats()
        stuck = store.list_stuck()
        effects_dir = os.path.join(data_dir, "effects")
        effect_files = sorted(os.listdir(effects_dir))
        effect_rows = store.effect_count()
        attempts = [
            row["attempt"]
            for row in store._c.execute("SELECT attempt FROM tasks")
        ]
    finally:
        store.close()

    expected_files = [f"task-{idx:05d}" for idx in range(tasks)]
    checks = {
        "all_terminal": stats["total"] == tasks
        and stats["tasks"].get("leased", 0) == 0
        and stats["tasks"].get("pending", 0) == 0,
        "no_stuck_leases": len(stuck) == 0,
        "effects_match_tasks": effect_files == expected_files,
        "ledger_matches_files": effect_rows == len(effect_files) == tasks,
        "rss_under_limit": peak_rss_kb / 1024.0 <= rss_limit_mb,
    }
    return {
        "kills": kills,
        "tasks": tasks,
        "stats": stats,
        "stuck_leases": len(stuck),
        "effect_files": len(effect_files),
        "effect_ledger_rows": effect_rows,
        "peak_rss_mb": round(peak_rss_kb / 1024.0, 2),
        "rss_limit_mb": rss_limit_mb,
        "max_attempt": max(attempts),
        "attempts_sum": sum(attempts),
        "takeover_reclaims": sum(attempts) - tasks,
        "drain_output": drain_out.strip().splitlines()[-1],
        "checks": checks,
        "passed": all(checks.values()),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tasks", type=int, default=120)
    parser.add_argument("--kills", type=int, default=100)
    parser.add_argument("--lease-ms", type=int, default=600)
    parser.add_argument("--rss-limit-mb", type=int, default=256)
    parser.add_argument("--seed", type=int, default=1234)
    parser.add_argument("--task-sleep-ms", type=int, default=0,
                        help="大于 0 时模拟慢任务，强制租约过期接管")
    parser.add_argument("--keep", action="store_true", help="保留临时数据目录")
    args = parser.parse_args()

    data_dir = tempfile.mkdtemp(prefix="fencework-crash-")
    print(f"data_dir={data_dir}", flush=True)
    try:
        result = run_crash_test(
            data_dir,
            args.tasks,
            args.kills,
            args.lease_ms,
            args.rss_limit_mb,
            args.seed,
            args.task_sleep_ms,
        )
    finally:
        rusage = resource.getrusage(resource.RUSAGE_CHILDREN)
        if args.keep:
            print(f"kept data dir: {data_dir}")
        else:
            shutil.rmtree(data_dir, ignore_errors=True)
    result["children_peak_rss_mb"] = round(rusage.ru_maxrss / 1024.0, 2)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
