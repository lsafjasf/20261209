"""Run the slow-disk gateway contract and print machine-readable metrics.

Example:

    python3 tools/stress.py --clients 96 --size-mb 8 --read-ms 3
"""

from __future__ import annotations

import argparse
import gc
import hashlib
import http.client
import json
import resource
import tempfile
import threading
import time
import tracemalloc
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.admission import AdmissionController
from gateway.disk import SlowDisk
from gateway.server import GatewayServer
from gateway.store import ObjectStore


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=96)
    parser.add_argument("--reads", type=int, default=2)
    parser.add_argument("--size-mb", type=int, default=8)
    parser.add_argument("--chunk-kb", type=int, default=256)
    parser.add_argument("--read-ms", type=float, default=3.0)
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument("--active", type=int, default=64)
    parser.add_argument("--critical-reserved", type=int, default=8)
    parser.add_argument("--queue", type=int, default=128)
    parser.add_argument("--wait-seconds", type=float, default=2.0)
    parser.add_argument("--budget-mb", type=int, default=512)
    parser.add_argument("--connections", type=int, default=256)
    parser.add_argument("--data-dir", default=None)
    return parser.parse_args()


def make_version(tag: int, size: int, chunk_size: int) -> list[bytes]:
    count = size // chunk_size
    chunks: list[bytes] = []
    for index in range(count):
        seed = hashlib.sha256(f"{tag}:{index}".encode()).digest()
        chunks.append((seed * ((chunk_size // len(seed)) + 1))[:chunk_size])
    return chunks


def digest_of(chunks: list[bytes]) -> str:
    hasher = hashlib.sha256()
    for chunk in chunks:
        hasher.update(chunk)
    return hasher.hexdigest()


def stream_get(
    connection: http.client.HTTPConnection, key: str
) -> tuple[int, str, int]:
    connection.request("GET", f"/objects/{key}")
    response = connection.getresponse()
    if response.status != 200:
        response.read()
        return response.status, "", 0
    hasher = hashlib.sha256()
    size = 0
    while True:
        chunk = response.read(64 * 1024)
        if not chunk:
            break
        hasher.update(chunk)
        size += len(chunk)
    return response.status, hasher.hexdigest(), size


def stream_put(
    connection: http.client.HTTPConnection,
    key: str,
    chunks: list[bytes],
) -> int:
    size = sum(len(chunk) for chunk in chunks)
    connection.putrequest("PUT", f"/objects/{key}")
    connection.putheader("Content-Length", str(size))
    connection.putheader("X-Gateway-Critical", "1")
    connection.endheaders()
    for chunk in chunks:
        connection.send(chunk)
    response = connection.getresponse()
    response.read()
    return response.status


def main() -> int:
    args = parse_args()
    object_size = args.size_mb * 1024 * 1024
    chunk_size = args.chunk_kb * 1024
    if object_size <= 0 or chunk_size <= 0:
        raise SystemExit("size and chunk must be positive")
    temp = tempfile.TemporaryDirectory(prefix="slowgw-stress-")
    root = Path(args.data_dir or temp.name)
    disk = SlowDisk(
        latency_seconds=args.read_ms / 1000.0, serialized=False
    )
    store = ObjectStore(
        root, chunk_size=chunk_size, disk=disk, gc_grace_seconds=0.5
    )
    store.start_gc(0.5)
    admission = AdmissionController(
        max_active=args.active,
        critical_reserved=args.critical_reserved,
        max_queue=args.queue,
        wait_timeout=args.wait_seconds,
        memory_budget_bytes=args.budget_mb * 1024 * 1024,
        per_request_bytes=2 * chunk_size + 128 * 1024,
        reject_fraction=0.10,
        max_defer_seconds=5.0,
        queue_overflow=args.connections,
    )
    gateway = GatewayServer(
        store, port=0, admission=admission, max_connections=args.connections
    ).start()

    static = make_version(100, object_size, chunk_size)
    first = make_version(1, object_size, chunk_size)
    store.put_stream("a", iter(static), length=object_size)
    store.put_stream("b", iter(first), length=object_size)
    allowed = {"a": {digest_of(static)}, "b": {digest_of(first)}}

    stop = threading.Event()
    lock = threading.Lock()
    statuses: list[int] = []
    latencies: list[float] = []
    failures: list[str] = []
    writer_errors: list[BaseException] = []

    def reader() -> None:
        host, port = gateway.address
        try:
            connection = http.client.HTTPConnection(host, port, timeout=20)
            for index in range(args.reads):
                key = "a" if index % 2 == 0 else "b"
                started = time.monotonic()
                status, digest, size = stream_get(connection, key)
                elapsed = time.monotonic() - started
                with lock:
                    statuses.append(status)
                    latencies.append(elapsed)
                    if status == 200 and (
                        size != object_size or digest not in allowed[key]
                    ):
                        failures.append(
                            f"{key}: size={size} hash={digest}"
                        )
            connection.close()
        except BaseException as exc:  # pragma: no cover
            with lock:
                failures.append(f"reader exception: {exc!r}")

    def writer() -> None:
        host, port = gateway.address
        try:
            connection = http.client.HTTPConnection(host, port, timeout=20)
            tag = 2
            while not stop.is_set():
                chunks = make_version(tag, object_size, chunk_size)
                with lock:
                    allowed["b"].add(digest_of(chunks))
                if stream_put(connection, "b", chunks) != 201:
                    raise AssertionError("writer PUT failed")
                tag += 1
            connection.close()
        except BaseException as exc:  # pragma: no cover
            with lock:
                writer_errors.append(exc)

    gc.collect()
    tracemalloc.start()
    started = time.monotonic()
    readers = [threading.Thread(target=reader) for _ in range(args.clients)]
    writers = [threading.Thread(target=writer) for _ in range(args.writers)]
    for thread in writers:
        thread.start()
    for thread in readers:
        thread.start()
    for thread in readers:
        thread.join()
    stop.set()
    for thread in writers:
        thread.join()
    elapsed = time.monotonic() - started
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    stats = gateway.stats()
    gateway.stop()
    store.close()
    temp.cleanup()

    ok = sum(1 for status in statuses if status == 200)
    rejected = len(statuses) - ok
    ratio = rejected / len(statuses) if statuses else 0.0
    ordered = sorted(latencies) or [0.0]

    def percentile(percent: float) -> float:
        position = min(len(ordered) - 1, int(percent * len(ordered)))
        return ordered[position]

    metrics = {
        "clients": args.clients,
        "reads": len(statuses),
        "object_size_mb": args.size_mb,
        "slow_read_ms": args.read_ms,
        "ok": ok,
        "rejected": rejected,
        "rejection_ratio": ratio,
        "admission_rejection_ratio": stats["admission"]["rejection_ratio"],
        "bytes_read_mb": (ok * object_size) / (1024 * 1024),
        "p50_ms": percentile(0.50) * 1000,
        "p95_ms": percentile(0.95) * 1000,
        "p99_ms": percentile(0.99) * 1000,
        "max_ms": max(ordered) * 1000,
        "elapsed_s": elapsed,
        "traced_peak_mb": peak / (1024 * 1024),
        "rss_peak_mb": rss_mb,
        "peak_reserved_mb": stats["admission"]["peak_reserved_bytes"]
        / (1024 * 1024),
        "memory_budget_mb": args.budget_mb,
        "failures": failures,
        "writer_errors": [repr(item) for item in writer_errors],
    }
    print(json.dumps(metrics, indent=2, sort_keys=True))
    passed = (
        not failures
        and not writer_errors
        and ratio <= 0.10
        and peak < args.budget_mb * 1024 * 1024
        and stats["admission"]["peak_reserved_bytes"]
        <= args.budget_mb * 1024 * 1024
    )
    print(
        "SUMMARY "
        + json.dumps(
            {
                "reads": len(statuses),
                "rejected_ratio": round(ratio, 4),
                "p99_ms": round(metrics["p99_ms"], 2),
                "traced_peak_mb": round(metrics["traced_peak_mb"], 2),
                "rss_peak_mb": round(rss_mb, 2),
                "passed": passed,
            },
            sort_keys=True,
        )
    )
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
