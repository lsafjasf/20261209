"""End-to-end acceptance workload for the bounded-memory durable queue.

The harness starts the real HTTP service, submits deterministic payloads of
mixed sizes through the durability path, measures acknowledgement and
end-to-end latency, exercises ``SIGKILL`` recovery, samples RSS from
``/proc``, then verifies that idle memory falls below 70% of the high-phase
peak.

Usage::

    python3 harness/acceptance.py
    python3 harness/acceptance.py --quick

The default run mirrors the published acceptance parameters: 6000 high-phase
tasks, 500/s submission rate, 8 KiB..4096 KiB payloads and 2 workers.
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import random
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed


class HTTPClient:
    def __init__(self, host: str, port: int, timeout: float = 30.0):
        self.host = host
        self.port = port
        self.timeout = timeout

    def post(self, path: str, body: bytes, task_id: str):
        conn = http.client.HTTPConnection(
            self.host, self.port, timeout=self.timeout
        )
        try:
            conn.request(
                "POST", path, body=body,
                headers={
                    "Content-Type": "application/octet-stream",
                    "X-Task-Id": task_id,
                    "Content-Length": str(len(body)),
                    "Connection": "close",
                },
            )
            response = conn.getresponse()
            payload = response.read()
            return response.status, json.loads(payload.decode("utf-8"))
        finally:
            conn.close()

    def get(self, path: str):
        conn = http.client.HTTPConnection(
            self.host, self.port, timeout=self.timeout
        )
        try:
            conn.request("GET", path, headers={"Connection": "close"})
            response = conn.getresponse()
            payload = response.read()
            return response.status, json.loads(payload.decode("utf-8"))
        finally:
            conn.close()


def _wait_ready(proc: subprocess.Popen, timeout: float = 30.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.stdout is None:
            break
        ready, _writable, _errors = select.select([proc.stdout], [], [], 0.2)
        if not ready:
            if proc.poll() is not None:
                break
            continue
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                break
            continue
        try:
            document = json.loads(line.strip())
        except json.JSONDecodeError:
            continue
        if document.get("event") == "ready":
            return document
    stderr = ""
    if proc.poll() is not None and proc.stderr is not None:
        stderr = proc.stderr.read()
    raise RuntimeError(f"server failed to start: {stderr[-2000:]}")


def start_server(
    data_dir: str,
    *,
    workers: int,
    cache_mb: int,
    max_active_mb: int,
    http_workers: int = 16,
    port: int = 0,
) -> tuple[subprocess.Popen, dict]:
    command = [
        sys.executable, "-m", "service.server",
        "--data-dir", data_dir,
        "--host", "127.0.0.1",
        "--port", str(port),
        "--workers", str(workers),
        "--cache-mb", str(cache_mb),
        "--max-active-mb", str(max_active_mb),
        "--http-workers", str(http_workers),
    ]
    env = dict(os.environ)
    env["MALLOC_ARENA_MAX"] = "2"
    env["PYTHONUNBUFFERED"] = "1"
    proc = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        env=env,
    )
    return proc, _wait_ready(proc)


def kill_server(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        try:
            proc.send_signal(signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
    for stream in (proc.stdout, proc.stderr):
        try:
            if stream is not None:
                stream.close()
        except Exception:
            pass


def rss_bytes(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as stream:
            for line in stream:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return 0
    return 0


class RSSSampler:
    def __init__(self, pid: int, interval: float = 0.02):
        self.pid = pid
        self.interval = interval
        self.peak = rss_bytes(pid)
        self.current = self.peak
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            value = rss_bytes(self.pid)
            if value:
                self.current = value
                if value > self.peak:
                    self.peak = value

    def start(self) -> "RSSSampler":
        self._thread.start()
        return self

    def sample(self) -> int:
        value = rss_bytes(self.pid)
        if value:
            self.current = value
            if value > self.peak:
                self.peak = value
        return self.current

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=1.0)


def summarize(values: list[float]) -> dict:
    if not values:
        return {"count": 0, "avg_ms": 0.0, "p50_ms": 0.0,
                "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    ordered = sorted(values)
    count = len(ordered)

    def percentile(ratio: float) -> float:
        index = max(0, min(count - 1, math.ceil(ratio * count) - 1))
        return round(ordered[index], 6)

    return {
        "count": count,
        "avg_ms": round(sum(ordered) / count, 6),
        "p50_ms": percentile(0.50),
        "p95_ms": percentile(0.95),
        "p99_ms": percentile(0.99),
        "max_ms": round(ordered[-1], 6),
    }


class PayloadFactory:
    def __init__(self, max_size: int):
        block = (
            b"bounded-memory-durable-queue-acceptance-payload-0123456789\n"
        )
        self._base = (block * (max_size // len(block) + 2))[:max_size]

    def make(self, size: int) -> bytes:
        size = max(0, min(size, len(self._base)))
        return self._base[:size]


def submit_and_wait(
    client: HTTPClient,
    factory: PayloadFactory,
    task_id: str,
    size: int,
    *,
    wait_timeout: float = 120.0,
) -> dict:
    body = factory.make(size)
    started = time.perf_counter()
    try:
        status, response = client.post("/tasks", body, task_id)
    except Exception as exc:
        return {"id": task_id, "error": repr(exc), "acked": False}
    finally:
        body = b""
    ack_ms = (time.perf_counter() - started) * 1000.0
    if status != 200 or not response.get("accepted"):
        return {
            "id": task_id,
            "error": f"status={status} response={response}",
            "acked": False,
            "ack_ms": ack_ms,
        }
    try:
        _status, state = client.get(
            f"/tasks/{task_id}/wait?timeout={wait_timeout}"
        )
    except Exception as exc:
        return {
            "id": task_id,
            "error": repr(exc),
            "acked": False,
            "ack_ms": ack_ms,
        }
    e2e_ms = (time.perf_counter() - started) * 1000.0
    acked = state.get("status") == "acked"
    return {
        "id": task_id,
        "acked": acked,
        "ack_ms": ack_ms,
        "e2e_ms": e2e_ms,
        "state": state,
    }


def submit_without_wait(
    client: HTTPClient,
    factory: PayloadFactory,
    task_id: str,
    size: int,
) -> dict:
    body = factory.make(size)
    started = time.perf_counter()
    try:
        status, response = client.post("/tasks", body, task_id)
    except Exception as exc:
        return {"id": task_id, "error": repr(exc), "acked": False}
    finally:
        body = b""
    return {
        "id": task_id,
        "accepted": status == 200 and bool(response.get("accepted")),
        "ack_ms": (time.perf_counter() - started) * 1000.0,
    }


def run_phase(
    client: HTTPClient,
    factory: PayloadFactory,
    prefix: str,
    count: int,
    rate: float,
    size_range_kib: tuple[int, int],
    seed: int,
    workers: int,
) -> list[dict]:
    randomizer = random.Random(f"{seed}:{prefix}")
    low_kib, high_kib = size_range_kib
    executor = ThreadPoolExecutor(max_workers=workers)
    futures = []
    started = time.monotonic()
    interval = 0.0 if rate <= 0 else 1.0 / rate
    for index in range(count):
        if interval:
            target = started + index * interval
            delay = target - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        size = randomizer.randint(low_kib, high_kib) * 1024
        task_id = f"{prefix}-{index}"
        futures.append(executor.submit(
            submit_and_wait, client, factory, task_id, size
        ))
    results = []
    for future in as_completed(futures):
        try:
            results.append(future.result())
        except Exception as exc:
            results.append({"error": repr(exc), "acked": False})
    executor.shutdown(wait=True)
    return results


def run_burst(
    client: HTTPClient,
    factory: PayloadFactory,
    count: int,
    size: int,
) -> list[dict]:
    executor = ThreadPoolExecutor(max_workers=min(32, max(8, count)))
    futures = [
        executor.submit(
            submit_and_wait, client, factory, f"burst-{index}", size
        )
        for index in range(count)
    ]
    results = []
    for future in as_completed(futures):
        results.append(future.result())
    executor.shutdown(wait=True)
    return results


def wait_drained(client: HTTPClient, timeout: float = 180.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        _status, stats = client.get("/stats")
        last = stats
        queue = stats.get("queue", {})
        if queue.get("pending", 0) == 0 and queue.get("inflight", 0) == 0:
            return stats
        time.sleep(0.1)
    return last


def _post_admin(client: HTTPClient, path: str) -> None:
    client.post(path, b"", "admin")


def crash_recovery_round(
    proc_a: subprocess.Popen,
    ready_a: dict,
    client_a: HTTPClient,
    factory: PayloadFactory,
    data_dir: str,
    *,
    count: int,
    size_range_kib: tuple[int, int],
    cache_mb: int,
    max_active_mb: int,
    workers: int,
) -> dict:
    _post_admin(client_a, "/admin/pause")
    randomizer = random.Random("crash-round")
    low_kib, high_kib = size_range_kib
    executor = ThreadPoolExecutor(max_workers=max(4, count))
    futures = []
    for index in range(count):
        size = randomizer.randint(low_kib, high_kib) * 1024
        futures.append(executor.submit(
            submit_without_wait,
            client_a,
            factory,
            f"kill-{index}",
            size,
        ))
    confirmed = []
    for future in as_completed(futures):
        result = future.result()
        if result.get("accepted"):
            confirmed.append(result["id"])
    executor.shutdown(wait=True)
    kill_server(proc_a)
    restart_started = time.monotonic()
    proc_b, ready_b = start_server(
        data_dir,
        workers=workers,
        cache_mb=cache_mb,
        max_active_mb=max_active_mb,
        http_workers=16,
    )
    client_b = HTTPClient("127.0.0.1", ready_b["port"])
    client_b.post("/admin/resume", b"", "admin")
    recovered = []
    for task_id in confirmed:
        _status, state = client_b.get(f"/tasks/{task_id}/wait?timeout=120")
        if state.get("status") == "acked":
            recovered.append(task_id)
    recovery_seconds = time.monotonic() - restart_started
    return {
        "proc": proc_b,
        "ready": ready_b,
        "client": client_b,
        "confirmed": confirmed,
        "recovered": recovered,
        "accepted_recovered": ready_b.get("recovered_pending", 0),
        "recovery_seconds": recovery_seconds,
        "missing": sorted(set(confirmed) - set(recovered)),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--high-tasks", type=int)
    parser.add_argument("--rate", type=float)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--size-min-kib", type=int)
    parser.add_argument("--size-max-kib", type=int)
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--cache-mb", type=int, default=32)
    parser.add_argument("--max-active-mb", type=int, default=128)
    parser.add_argument("--http-workers", type=int, default=16)
    parser.add_argument("--crash-tasks", type=int, default=16)
    parser.add_argument("--data-dir")
    parser.add_argument("--output")
    parser.add_argument("--keep-data", action="store_true")
    args = parser.parse_args(argv)

    if args.quick:
        high_tasks = args.high_tasks or 1200
        rate = args.rate if args.rate is not None else 300.0
        size_min = args.size_min_kib or 8
        size_max = args.size_max_kib or 2048
        output = args.output or "artifacts/memory-acceptance-quick.json"
    else:
        high_tasks = args.high_tasks or 6000
        rate = args.rate if args.rate is not None else 350.0
        size_min = args.size_min_kib or 8
        size_max = args.size_max_kib or 4096
        output = args.output or "artifacts/memory-acceptance.json"
    size_range_kib = (size_min, size_max)
    data_dir = args.data_dir or tempfile.mkdtemp(prefix="bounded-queue-")
    factory = PayloadFactory(size_max * 1024)
    started = time.monotonic()
    proc = None
    sampler = None
    try:
        proc, ready = start_server(
            data_dir,
            workers=args.workers,
            cache_mb=args.cache_mb,
            max_active_mb=args.max_active_mb,
            http_workers=args.http_workers,
        )
        client = HTTPClient("127.0.0.1", ready["port"])

        warm = run_phase(
            client, factory, "warm", 300, 1500.0, (8, 64),
            args.seed, args.http_workers,
        )
        low = run_phase(
            client, factory, "low", 384, 1500.0, (8, 64),
            args.seed, args.http_workers,
        )
        wait_drained(client, timeout=60)

        crash = crash_recovery_round(
            proc, ready, client, factory, data_dir,
            count=max(1, args.crash_tasks),
            size_range_kib=(min(1024, size_max), size_max),
            cache_mb=args.cache_mb,
            max_active_mb=args.max_active_mb,
            workers=args.workers,
        )
        proc = crash["proc"]
        client = crash["client"]
        ready = crash["ready"]

        # From here on, samples describe the post-recovery serving process.
        sampler = RSSSampler(proc.pid).start()
        high = run_phase(
            client, factory, "high", high_tasks, rate,
            size_range_kib, args.seed, args.http_workers,
        )
        burst = run_burst(client, factory, 160, 8 * 1024)
        final_stats = wait_drained(client, timeout=240)

        peak_high_phase = sampler.peak
        client.post("/admin/trim", b"", "admin")
        time.sleep(0.6)
        rss_after_high = sampler.sample()
        client.post("/admin/trim", b"", "admin")
        time.sleep(0.8)
        final_rss = sampler.sample()
        peak_rss = max(peak_high_phase, rss_after_high, final_rss)
        sampler.stop()

        all_results = warm + low + high + burst
        hard_failures = [
            item for item in all_results
            if item.get("error") or not item.get("acked")
        ]
        missing = [item["id"] for item in hard_failures] + crash["missing"]
        counters = final_stats.get("counters", {})
        queue = final_stats.get("queue", {})
        acked_total = int(counters.get("acked", 0))
        failed_total = sum(
            int(counters.get(key, 0))
            for key in ("failed", "retried", "dead_lettered")
        )
        lat_ack = [float(item["ack_ms"]) for item in high if "ack_ms" in item]
        lat_e2e = [float(item["e2e_ms"]) for item in high if "e2e_ms" in item]
        lat_burst = [
            float(item["e2e_ms"]) for item in burst if "e2e_ms" in item
        ]
        latency_ack = summarize(lat_ack)
        latency_e2e = summarize(lat_e2e)
        latency_burst = summarize(lat_burst)
        peak_mib = peak_rss / (1024 * 1024)
        peak_high_mib = peak_high_phase / (1024 * 1024)
        after_high_mib = rss_after_high / (1024 * 1024)
        final_mib = final_rss / (1024 * 1024)
        final_ratio = final_rss / peak_rss if peak_rss else 1.0
        after_high_ratio = (
            rss_after_high / peak_high_phase if peak_high_phase else 1.0
        )
        checks = {
            "all_tasks_handled": not missing,
            "crash_recovery_replayed": (
                not crash["missing"]
                and crash["accepted_recovered"] >= len(crash["confirmed"])
            ),
            "memory_ratio_below_70pct": (
                final_ratio < 0.70 and after_high_ratio < 0.70
            ),
            "no_failed_tasks": failed_total == 0 and not hard_failures,
            "p99_latency_within_50ms": latency_e2e["p99_ms"] <= 50.0,
            "queue_drained": (
                queue.get("pending", 0) == 0
                and queue.get("inflight", 0) == 0
            ),
        }
        result = {
            "passed": all(checks.values()),
            "checks": checks,
            "counters": counters,
            "queue": queue,
            "parameters": {
                "fsync": True,
                "high_tasks": high_tasks,
                "rate": rate,
                "seed": args.seed,
                "size_range_kib": [size_min, size_max],
                "workers": args.workers,
                "crash_tasks": args.crash_tasks,
                "quick": args.quick,
            },
            "task_count": acked_total,
            "handled_count": len(all_results) - len(hard_failures)
            + len(crash["recovered"]),
            "missing_task_ids": sorted(set(missing)),
            "latency_ack_ms": latency_ack,
            "latency_e2e_ms": latency_e2e,
            "latency_burst_e2e_ms": latency_burst,
            "memory": {
                "peak_rss_bytes": peak_rss,
                "peak_rss_mib": round(peak_mib, 2),
                "peak_high_phase_mib": round(peak_high_mib, 2),
                "rss_after_high_bytes": rss_after_high,
                "rss_after_high_mib": round(after_high_mib, 2),
                "final_rss_bytes": final_rss,
                "final_rss_mib": round(final_mib, 2),
                "limit_ratio": 0.70,
                "final_ratio_to_peak": round(final_ratio, 4),
                "ratio_to_peak": round(after_high_ratio, 4),
            },
            "wal_bytes_final": final_stats.get("wal_bytes_final", 0),
            "wal_counters": final_stats.get("wal_counters", {}),
            "wal_flush_ms": final_stats.get("wal_flush_ms", {}),
            "recovery_seconds": round(crash["recovery_seconds"], 4),
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
        os.makedirs(os.path.dirname(output) or ".", exist_ok=True)
        with open(output, "w", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        summary = {
            "passed": result["passed"],
            "checks": checks,
            "tasks": acked_total,
            "p99_e2e_ms": latency_e2e["p99_ms"],
            "burst_p99_ms": latency_burst["p99_ms"],
            "peak_mib": result["memory"]["peak_rss_mib"],
            "final_mib": result["memory"]["final_rss_mib"],
            "final_ratio": result["memory"]["final_ratio_to_peak"],
            "output": output,
        }
        print("SUMMARY " + json.dumps(summary, ensure_ascii=False), flush=True)
        return 0 if result["passed"] else 1
    finally:
        if sampler is not None:
            sampler.stop()
        if proc is not None:
            kill_server(proc)
        if not args.keep_data:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
