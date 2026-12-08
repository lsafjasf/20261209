"""Runnable demo of the safe-reclaiming object store.

Simulates a production-like workload for a few seconds and prints the
four contract metrics:
  mis-deletions (must be 0), space reclaimed, capacity bound, and
  read tail latency (must stay <= 80 ms).

Usage: python3 demo.py [duration_seconds]
"""

import random
import shutil
import statistics
import sys
import tempfile
import threading
import time

from safestore import CapacityError, NotFoundError, ObjectStore
from tests.payloads import make_payload, validate_payload

DURATION_S = float(sys.argv[1]) if len(sys.argv) > 1 else 5.0
HIGH_WATERMARK = 4 * 1024 * 1024
KEY_SPACE = 128
LATENCY_BUDGET_S = 0.080


def main() -> int:
    root = tempfile.mkdtemp(prefix="safestore-demo-")
    store = ObjectStore(
        root,
        grace_period=0.05,
        sweep_interval=0.005,
        high_watermark=HIGH_WATERMARK,
        put_timeout=1.0,
    )
    stop = threading.Event()
    latencies: list[float] = []
    lat_lock = threading.Lock()
    errors: list[str] = []

    def writer() -> None:
        seq = 0
        while not stop.is_set():
            seq += 1
            key = f"obj-{random.randrange(KEY_SPACE)}"
            size = random.choice([4096, 16384, 65536])
            try:
                store.put(key, make_payload(key, seq, size))
            except CapacityError:
                time.sleep(0.01)

    def reader() -> None:
        local: list[float] = []
        while not stop.is_set():
            key = f"obj-{random.randrange(KEY_SPACE)}"
            start = time.perf_counter()
            try:
                validate_payload(store.read(key))
            except NotFoundError:
                pass
            except ValueError as exc:
                errors.append(f"integrity: {exc}")
            local.append(time.perf_counter() - start)
        with lat_lock:
            latencies.extend(local)

    def deleter() -> None:
        while not stop.is_set():
            store.delete(f"obj-{random.randrange(KEY_SPACE)}")
            time.sleep(0.002)

    threads = [threading.Thread(target=writer) for _ in range(4)]
    threads += [threading.Thread(target=reader) for _ in range(8)]
    threads += [threading.Thread(target=deleter) for _ in range(2)]
    for thread in threads:
        thread.start()

    peak_bytes = 0
    t0 = time.monotonic()
    while time.monotonic() - t0 < DURATION_S:
        peak_bytes = max(peak_bytes, store.total_bytes)
        time.sleep(0.05)
    stop.set()
    for thread in threads:
        thread.join()

    for i in range(KEY_SPACE):
        store.delete(f"obj-{i}")
    deadline = time.monotonic() + 10
    while store.total_bytes and time.monotonic() < deadline:
        time.sleep(0.02)

    ordered = sorted(latencies)
    p99 = ordered[int(len(ordered) * 0.99)] if ordered else 0.0
    stats = store.stats
    print("=== safestore demo ===")
    print(f"duration:            {DURATION_S:.1f}s")
    print(f"puts:                {stats.puts}")
    print(f"reads:               {stats.reads}")
    print(f"deletes:             {stats.deletes}")
    print(f"integrity errors:    {len(errors)}")
    print(f"mis-deletions:       {stats.mis_deletions}  (contract: 0)")
    print(f"reclaimed:           {stats.reclaimed_bytes/2**20:.1f} MiB "
          f"in {stats.reclaimed_objects} objects")
    print(f"bytes after drain:   {store.total_bytes}  (contract: 0)")
    print(f"peak bytes:          {peak_bytes/2**20:.2f} MiB "
          f"(high watermark {HIGH_WATERMARK/2**20:.0f} MiB)")
    print(f"read p50:            {statistics.median(ordered)*1e3:.2f} ms")
    print(f"read p99:            {p99*1e3:.2f} ms "
          f"(contract: <= {LATENCY_BUDGET_S*1e3:.0f} ms)")

    ok = (
        stats.mis_deletions == 0
        and not errors
        and store.total_bytes == 0
        and peak_bytes <= HIGH_WATERMARK
        and p99 <= LATENCY_BUDGET_S
    )
    store.close()
    shutil.rmtree(root, ignore_errors=True)
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
