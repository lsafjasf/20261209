"""Cross-process store-only latency benchmark (no HTTP layer)."""

import multiprocessing as mp
import os
import tempfile
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
import sys

sys.path.insert(0, ROOT)

from quota.store import QuotaStore  # noqa: E402


def worker(db, duration, queue):
    store = QuotaStore(db)
    samples = []
    end = time.time() + duration
    while time.time() < end:
        start = time.perf_counter()
        store.try_acquire("q")
        samples.append((time.perf_counter() - start) * 1000)
    store.close()
    queue.put(samples)


def main():
    tmp = tempfile.mkdtemp(prefix="store-proc-")
    db = os.path.join(tmp, "q.db")
    total = 200_000
    QuotaStore(db).create_quota("q", total)
    queue = mp.Queue()
    procs = [mp.Process(target=worker, args=(db, 6, queue)) for _ in range(3)]
    for proc in procs:
        proc.start()
    samples = []
    for _ in procs:
        samples.extend(queue.get())
    for proc in procs:
        proc.join()
    samples.sort()
    n = len(samples)
    over30 = sum(1 for v in samples if v > 30)
    print(
        f"3-proc store: n={n} p50={samples[n // 2]:.3f} "
        f"p95={samples[int(n * 0.95)]:.3f} p99={samples[int(n * 0.99)]:.3f} "
        f"p999={samples[int(n * 0.999)]:.3f} max={samples[-1]:.3f}"
    )
    print(f"  >30ms: {over30} ({100 * over30 / n:.3f}%)")
    final = QuotaStore(db).get("q")
    assert final["used"] == total, f"oversell/undersell: {final}"
    print(f"no-oversell check: used={final['used']} == total={total}")


if __name__ == "__main__":
    main()
