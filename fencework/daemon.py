"""命令行入口：入队、运行工作进程、查看状态、尾延迟基准。

内置的文件副作用处理器模拟“非幂等下游”：实际写文件动作发生在
围栏校验通过之后、并以任务 ID 为幂等键落账，可直接用于崩溃接管验收。
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time

from .store import Store
from .worker import LeaseGuard, Worker


def make_file_handler(effects_dir: str, task_sleep_ms: int = 0):
    """返回一个写入 effects_dir/<task_id> 的业务处理器。"""

    os.makedirs(effects_dir, exist_ok=True)

    def handler(payload: bytes, guard: LeaseGuard) -> bytes:
        target = os.path.join(effects_dir, guard.task_id)

        if task_sleep_ms > 0:
            # 模拟长耗时业务：失权后 check() 会在此处或副作用入口抛出。
            guard.check()
            time.sleep(task_sleep_ms / 1000.0)

        def write_file() -> bytes:
            # 模拟真实下游的非幂等写入；只有围栏通过才会执行。
            with open(target, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            return payload

        guard.commit_effect(write_file)
        return payload

    return handler


def _open_store(args: argparse.Namespace) -> Store:
    return Store(os.path.join(args.data_dir, "fencework.db"))


def cmd_enqueue(args: argparse.Namespace) -> int:
    store = _open_store(args)
    try:
        payload = args.payload.encode("utf-8")
        for idx in range(args.count):
            task_id = args.id_prefix if args.count == 1 else f"{args.id_prefix}-{idx:05d}"
            store.enqueue(task_id, payload, max_attempts=args.max_attempts)
        print(json.dumps({"enqueued": args.count}))
    finally:
        store.close()
    return 0


def cmd_stats(args: argparse.Namespace) -> int:
    store = _open_store(args)
    try:
        print(json.dumps(store.stats(), indent=2, sort_keys=True))
    finally:
        store.close()
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    store = _open_store(args)
    effects_dir = os.path.join(args.data_dir, "effects")
    heartbeat_ms = args.heartbeat_ms or max(50, args.lease_ms // 3)
    worker = Worker(
        store,
        make_file_handler(effects_dir, args.task_sleep_ms),
        concurrency=args.concurrency,
        lease_ms=args.lease_ms,
        heartbeat_ms=heartbeat_ms,
        retry_backoff_ms=args.retry_backoff_ms,
    )

    def handle_signal(signum, _frame) -> None:  # pragma: no cover
        print(json.dumps({"event": "shutdown", "signal": signum}), flush=True)
        worker.stop(args.grace_seconds)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    worker.start()
    print(
        json.dumps(
            {
                "event": "ready",
                "worker_id": worker.worker_id,
                "db": store.db_path,
                "effects_dir": effects_dir,
            }
        ),
        flush=True,
    )
    try:
        if args.drain:
            _wait_drain(worker, args.idle_timeout_s)
        else:
            while not worker._stop.is_set():  # noqa: SLF001 - 信号驱动
                time.sleep(0.2)
    finally:
        worker.stop(args.grace_seconds)
        store.checkpoint()
        store.close()
    print(json.dumps({"event": "stopped", **_worker_counters(worker)}), flush=True)
    return 0


def _wait_drain(worker: Worker, idle_timeout_s: float) -> None:
    idle_since: float | None = None
    while not worker._stop.is_set():  # noqa: SLF001
        time.sleep(0.05)
        tasks = worker.store.stats()["tasks"]
        if sum(tasks.values()) == 0 or sum(tasks.get(k, 0) for k in (
            "pending",
            "leased",
        )) == 0:
            if idle_since is None:
                idle_since = time.monotonic()
            elif time.monotonic() - idle_since >= idle_timeout_s:
                worker._stop.set()  # noqa: SLF001
                return
        else:
            idle_since = None


def _worker_counters(worker: Worker) -> dict:
    return {
        "completed": worker.completed,
        "dead_lettered": worker.dead_lettered,
        "fenced": worker.fenced,
    }


def cmd_bench_claim(args: argparse.Namespace) -> int:
    store = _open_store(args)
    try:
        for idx in range(args.tasks):
            store.enqueue(f"bench-{os.getpid()}-{idx:07d}", b"x")
        latencies_ms: list[float] = []
        leases = []
        for _ in range(args.tasks):
            begin = time.perf_counter()
            lease = store.claim(f"bench-{os.getpid()}", args.lease_ms)
            latencies_ms.append((time.perf_counter() - begin) * 1000.0)
            assert lease is not None
            leases.append(lease)
        latencies_ms.sort()

        def pct(p: float) -> float:
            return latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * p))]

        result = {
            "claims": len(latencies_ms),
            "min_ms": round(latencies_ms[0], 3),
            "p50_ms": round(pct(0.50), 3),
            "p95_ms": round(pct(0.95), 3),
            "p99_ms": round(pct(0.99), 3),
            "max_ms": round(latencies_ms[-1], 3),
            "budget_ms": args.budget_ms,
            "pass": pct(0.99) <= args.budget_ms,
        }
        print(json.dumps(result, indent=2))
        return 0 if result["pass"] else 2
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="fencework")
    parser.add_argument("--data-dir", default="./data")
    sub = parser.add_subparsers(dest="command", required=True)

    enq = sub.add_parser("enqueue", help="入队任务")
    enq.add_argument("id_prefix")
    enq.add_argument("payload")
    enq.add_argument("--count", type=int, default=1)
    enq.add_argument("--max-attempts", type=int, default=5)
    enq.set_defaults(func=cmd_enqueue)

    run = sub.add_parser("run", help="运行工作进程")
    run.add_argument("--concurrency", type=int, default=4)
    run.add_argument("--lease-ms", type=int, default=5000)
    run.add_argument("--heartbeat-ms", type=int, default=0,
                     help="0 表示按 lease-ms/3 自动选择，保证续租早于过期")
    run.add_argument("--retry-backoff-ms", type=int, default=250)
    run.add_argument("--grace-seconds", type=float, default=10.0)
    run.add_argument("--drain", action="store_true", help="排空队列后退出")
    run.add_argument("--idle-timeout-s", type=float, default=2.0)
    run.add_argument("--task-sleep-ms", type=int, default=0,
                     help="模拟业务处理耗时，用于压测租约接管")
    run.set_defaults(func=cmd_run)

    stats = sub.add_parser("stats", help="输出任务与副作用统计")
    stats.set_defaults(func=cmd_stats)

    bench = sub.add_parser("bench-claim", help="领取尾延迟基准")
    bench.add_argument("--tasks", type=int, default=2000)
    bench.add_argument("--lease-ms", type=int, default=5000)
    bench.add_argument("--budget-ms", type=float, default=80.0)
    bench.set_defaults(func=cmd_bench_claim)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
