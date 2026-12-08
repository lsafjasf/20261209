"""Ad-hoc HTTP latency benchmark against a running server instance."""

import http.client
import sys
import threading
import time


def bench(port, workers, n):
    samples = []
    lock = threading.Lock()

    def worker():
        conn = http.client.HTTPConnection("127.0.0.1", port)
        conn.request(
            "PUT", "/quota/bench", b'{"total": 100000000}',
            {"Content-Type": "application/json"},
        )
        conn.getresponse().read()
        local = []
        for _ in range(n):
            t0 = time.perf_counter()
            conn.request(
                "POST", "/quota/bench/acquire", b'{"amount": 1}',
                {"Content-Type": "application/json"},
            )
            resp = conn.getresponse()
            resp.read()
            local.append((time.perf_counter() - t0) * 1000)
        conn.close()
        with lock:
            samples.extend(local)

    threads = [threading.Thread(target=worker) for _ in range(workers)]
    start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start
    samples.sort()
    print(
        f"workers={workers} n={n} throughput={len(samples) / elapsed:.0f}/s "
        f"p50={samples[len(samples) // 2]:.2f} p99={samples[int(len(samples) * 0.99)]:.2f} "
        f"max={samples[-1]:.2f}"
    )


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 19001
    bench(port, 1, 1000)
    bench(port, 4, 1000)
    bench(port, 8, 300)
