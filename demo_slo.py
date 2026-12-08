"""Print measured SLO numbers for the online rebuild protocol.

Run with: python3 demo_slo.py
"""

import threading

from index_rebuild import DataEngine, RebuildManager, WriteOutcome

THREADS = 8
PER_THREAD = 600
WRITE_COST = 0.0005


def percentile(samples, pct):
    ordered = sorted(samples)
    index = min(len(ordered) - 1, int(round(pct / 100 * (len(ordered) - 1))))
    return ordered[index]


def workload(manager, start):
    def worker(worker_id):
        for offset in range(PER_THREAD):
            index = start + worker_id * PER_THREAD + offset
            value = None if index % 37 == 0 else f"v{index}".encode()
            manager.submit_write(f"k{index}", value)

    threads = [threading.Thread(target=worker, args=(wid,)) for wid in range(THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def main():
    # Latency SLO: identical workload with and without a rebuild, no faults,
    # so the numbers isolate the rebuild protocol's own scheduling impact.
    baseline_engine = DataEngine(shard_count=8, write_cost=WRITE_COST)
    baseline = RebuildManager(baseline_engine)
    workload(baseline, 0)

    clean_engine = DataEngine(shard_count=8, write_cost=WRITE_COST)
    clean_manager = RebuildManager(clean_engine, build_delay=0.001)
    for i in range(1000):
        clean_manager.submit_write(f"seed{i}", f"s{i}".encode())
    clean_manager.start_rebuild()
    workload(clean_manager, 10_000)
    clean_state = clean_manager.wait_until_done(timeout=60)

    # Error-rate SLO: separate run with injected transient fault bursts.
    engine = DataEngine(shard_count=8, write_cost=WRITE_COST)
    manager = RebuildManager(engine, build_delay=0.001)
    for i in range(1000):
        manager.submit_write(f"seed{i}", f"s{i}".encode())
    manager.start_rebuild()
    total = THREADS * PER_THREAD
    fault_thread = threading.Thread(
        target=engine.inject_fault_bursts, args=(total // 200, 2)
    )
    fault_thread.start()
    workload(manager, 10_000)
    fault_thread.join()
    state = manager.wait_until_done(timeout=60)

    failed = manager.metrics.failed
    error_rate = failed / max(1, manager.metrics.attempted)
    p99_ratio = percentile(clean_manager.metrics.latencies, 99) / percentile(
        baseline.metrics.latencies, 99
    )
    p999_ratio = percentile(clean_manager.metrics.latencies, 99.9) / percentile(
        baseline.metrics.latencies, 99.9
    )
    missing = [
        index
        for index in range(10_000, 10_000 + total)
        if manager.read(f"k{index}") != (
            None if index % 37 == 0 else f"v{index}".encode()
        )
    ]

    print(f"final states         : clean={clean_state.value}, faults={state.value}")
    print(f"write error rate     : {error_rate:.4%} (limit 0.1%)")
    print(f"p99 tail ratio       : {p99_ratio:.2f}x baseline (limit 1.40x)")
    print(f"p99.9 tail ratio     : {p999_ratio:.2f}x baseline (limit 1.40x)")
    print(f"missing records      : {len(missing)} (required 0)")
    print(f"retried writes       : {manager.metrics.retried}")
    clean_missing = [
        index
        for index in range(10_000, 10_000 + total)
        if clean_manager.read(f"k{index}") != (
            None if index % 37 == 0 else f"v{index}".encode()
        )
    ]
    print(f"clean-run missing    : {len(clean_missing)} (required 0)")


if __name__ == "__main__":
    main()
