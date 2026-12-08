"""1 GiB upload benchmark: lifecycle-safe store vs. naive baseline.

Baseline: stream 1 GiB into a single file, then close+rename it into
place (tail = post-write commit work).  Store: the same byte stream
through ObjectStore's begin/write/finalize lifecycle.

Checks (limits mirrored in the emitted JSON):
  - throughput slowdown vs baseline        <= 10 %
  - finalize tail delay vs baseline        <= 20 %
  - peak extra disk beyond object payload  <= 256 MiB
  - peak RSS growth                        <= 256 MiB

Usage: python3 bench_1gb.py [--runs N] [--out artifacts/bench_1gb.json]
"""

import argparse
import hashlib
import json
import os
import random
import shutil
import statistics
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from upload_store import ObjectStore, DEFAULT_CHUNK_SIZE, DEFAULT_STAGING_LIMIT

SIZE = 1024 * 1024 * 1024  # 1 GiB
LIMITS = {
    "max_slowdown_pct": 10.0,
    "max_tail_delay_pct": 20.0,
    "max_extra_disk_bytes": DEFAULT_STAGING_LIMIT,
    "max_extra_memory_bytes": DEFAULT_STAGING_LIMIT,
}


def gen_chunks(seed, size=SIZE, chunk_size=DEFAULT_CHUNK_SIZE):
    """Deterministic pseudo-random stream, one chunk at a time."""
    rng = random.Random(seed)
    remaining = size
    while remaining > 0:
        n = min(chunk_size, remaining)
        yield rng.randbytes(n)
        remaining -= n


def rss_bytes():
    # statm is a single cheap read; units are pages.
    with open("/proc/self/statm") as fh:
        return int(fh.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")


def dir_bytes(path):
    total = 0
    for dirpath, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(dirpath, name)).st_size
            except FileNotFoundError:
                pass
    return total


class Monitor(threading.Thread):
    """Samples store-root disk usage and process RSS while uploading.

    RSS is sampled aggressively (one cheap read); directory walks are
    throttled so the sampler never measurably contends for the GIL.
    """

    def __init__(self, root, rss_interval=0.003, dir_interval=0.025):
        super().__init__(daemon=True)
        self._root = root
        self._staging = os.path.join(root, "staging")
        self._rss_interval = rss_interval
        self._dir_interval = dir_interval
        self._stop = threading.Event()
        self.peak_root = 0
        self.peak_staging = 0
        self.peak_rss = 0

    def run(self):
        next_dir = 0.0
        while not self._stop.is_set():
            self.peak_rss = max(self.peak_rss, rss_bytes())
            now = time.monotonic()
            if now >= next_dir:
                self.peak_root = max(self.peak_root, dir_bytes(self._root))
                self.peak_staging = max(
                    self.peak_staging, dir_bytes(self._staging))
                next_dir = now + self._dir_interval
            time.sleep(self._rss_interval)

    def stop(self):
        self._stop.set()
        self.join()


def run_baseline(workdir, seed):
    os.makedirs(workdir, exist_ok=True)
    monitor = Monitor(workdir)  # same sampling load as the store run
    monitor.start()
    tmp_path = os.path.join(workdir, "upload.tmp")
    hasher = hashlib.sha256()
    start = time.perf_counter()
    with open(tmp_path, "wb") as fh:
        for chunk in gen_chunks(seed):
            fh.write(chunk)
            hasher.update(chunk)
    tail_start = time.perf_counter()
    object_id = hasher.hexdigest()
    final_path = os.path.join(workdir, object_id)
    os.replace(tmp_path, final_path)
    tail = time.perf_counter() - tail_start
    total = time.perf_counter() - start
    monitor.stop()
    return {"total_seconds": total, "tail_ms": tail * 1000.0,
            "object_id": object_id}


def run_store(root, seed):
    store = ObjectStore(root)
    monitor = Monitor(root)
    rss_before = rss_bytes()
    monitor.start()
    session = store.begin_upload()
    start = time.perf_counter()
    for chunk in gen_chunks(seed):
        session.write(chunk)
    tail_start = time.perf_counter()
    object_id = session.finalize()
    tail = time.perf_counter() - tail_start
    total = time.perf_counter() - start
    monitor.stop()
    store.close()  # flush janitor so stats reflect drained staging
    # Read back and re-hash to prove the committed object is intact.
    hasher = hashlib.sha256()
    verified = 0
    with store.open_object(object_id) as reader:
        while True:
            block = reader.read(DEFAULT_CHUNK_SIZE)
            if not block:
                break
            hasher.update(block)
            verified += len(block)
    return {
        "total_seconds": total,
        "tail_ms": tail * 1000.0,
        "object_id": object_id,
        "verified_bytes": verified,
        "verified_object_id": hasher.hexdigest(),
        "peak_root_bytes": monitor.peak_root,
        "peak_extra_disk_bytes": max(0, monitor.peak_root - verified),
        # Exact in-process high-water mark, cross-checked by the sampler.
        "peak_staging_bytes": max(
            monitor.peak_staging,
            store.stats()["staging_reserved_peak_bytes"]),
        "peak_rss_delta_bytes": max(0, monitor.peak_rss - rss_before),
        "stats_after": store.stats(),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", default="artifacts/bench_1gb.json")
    parser.add_argument("--workdir", default=None,
                        help="scratch dir for the 1 GiB payloads; defaults "
                             "to .bench-tmp next to this script (tmpfs /tmp "
                             "is avoided on purpose)")
    args = parser.parse_args()

    if args.workdir:
        workdir = os.path.abspath(args.workdir)
        os.makedirs(workdir, exist_ok=True)
    else:
        here = os.path.dirname(os.path.abspath(__file__))
        workdir = tempfile.mkdtemp(prefix=".bench-tmp-", dir=here)
    baseline_runs, store_runs = [], []
    try:
        for i in range(args.runs):
            seed = f"bench-{i}"
            bdir = os.path.join(workdir, f"baseline-{i}")
            baseline_runs.append(run_baseline(bdir, seed))
            shutil.rmtree(bdir, ignore_errors=True)
            sdir = os.path.join(workdir, f"store-{i}")
            store_runs.append(run_store(sdir, seed))
            shutil.rmtree(sdir, ignore_errors=True)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    baseline = {
        "total_seconds": statistics.median(r["total_seconds"] for r in baseline_runs),
        "tail_ms": statistics.median(r["tail_ms"] for r in baseline_runs),
        "object_id": baseline_runs[0]["object_id"],
    }
    store = {
        "total_seconds": statistics.median(r["total_seconds"] for r in store_runs),
        "tail_ms": statistics.median(r["tail_ms"] for r in store_runs),
        "object_id": store_runs[0]["object_id"],
        "verified_bytes": store_runs[0]["verified_bytes"],
        "verified_object_id": store_runs[0]["verified_object_id"],
        "peak_root_bytes": max(r["peak_root_bytes"] for r in store_runs),
        "peak_extra_disk_bytes": max(r["peak_extra_disk_bytes"] for r in store_runs),
        "peak_staging_bytes": max(r["peak_staging_bytes"] for r in store_runs),
        "peak_rss_delta_bytes": max(r["peak_rss_delta_bytes"] for r in store_runs),
        "stats_after": store_runs[-1]["stats_after"],
    }
    slowdown = (store["total_seconds"] - baseline["total_seconds"]) \
        / baseline["total_seconds"] * 100.0
    tail_delay = (store["tail_ms"] - baseline["tail_ms"]) \
        / baseline["tail_ms"] * 100.0

    checks = {
        "object_ids_match": baseline["object_id"] == store["object_id"],
        "verified": store["verified_bytes"] == SIZE
        and store["verified_object_id"] == store["object_id"],
        "slowdown_within_limit": slowdown <= LIMITS["max_slowdown_pct"],
        "tail_within_limit": tail_delay <= LIMITS["max_tail_delay_pct"],
        "disk_within_limit": store["peak_extra_disk_bytes"]
        <= LIMITS["max_extra_disk_bytes"],
        "memory_within_limit": store["peak_rss_delta_bytes"]
        <= LIMITS["max_extra_memory_bytes"],
        "staging_drained": store["stats_after"]["staging_reserved_bytes"] == 0
        and store["stats_after"]["staging_disk_bytes"] == 0,
    }
    report = {
        "size_bytes": SIZE,
        "chunk_size": DEFAULT_CHUNK_SIZE,
        "runs": args.runs,
        "baseline": baseline,
        "store": store,
        "runs_detail": {
            "baseline_totals": [r["total_seconds"] for r in baseline_runs],
            "store_totals": [r["total_seconds"] for r in store_runs],
            "baseline_tails_ms": [r["tail_ms"] for r in baseline_runs],
            "store_tails_ms": [r["tail_ms"] for r in store_runs],
        },
        "throughput_slowdown_pct": slowdown,
        "tail_delay_pct": tail_delay,
        "limits": LIMITS,
        "checks": checks,
        "passed": all(checks.values()),
    }
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
