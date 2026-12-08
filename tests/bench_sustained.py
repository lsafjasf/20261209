"""Sustained-load latency + no-oversell benchmark across instances."""

import http.client
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from quota.store import QuotaStore  # noqa: E402


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def req(conn, method, path, body):
    conn.request(method, path, body=body,
                 headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    return resp.status, resp.read()


def main():
    tmp = tempfile.mkdtemp(prefix="quota-bench-")
    db = os.path.join(tmp, "q.db")
    ports = [free_port() for _ in range(int(os.environ.get("N_INST", "3")))]
    bootstrap = QuotaStore(db)
    bootstrap.create_quota("q", 1_000_000)
    bootstrap.close()

    procs = []
    for port in ports:
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "quota.server", "--db", db,
            "--port", str(port), "--sync", "FULL"],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        ))
    try:
        deadline = time.time() + 20
        while time.time() < deadline:
            ok = True
            for port in ports:
                try:
                    conn = http.client.HTTPConnection("127.0.0.1", port)
                    status, _ = req(conn, "GET", "/health", None)
                    conn.close()
                    ok = ok and status == 200
                except OSError:
                    ok = False
            if ok:
                break
            time.sleep(0.1)

        samples = []
        samples_lock = threading.Lock()
        stop = threading.Event()

        def worker(worker_id):
            conn = http.client.HTTPConnection(
                "127.0.0.1", ports[worker_id % len(ports)]
            )
            local = []
            while not stop.is_set():
                t0 = time.perf_counter()
                req(conn, "POST", "/quota/q/acquire", b'{"amount": 1}')
                local.append((time.perf_counter() - t0) * 1000)
            conn.close()
            with samples_lock:
                samples.extend(local)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
        start = time.perf_counter()
        for t in threads:
            t.start()
        time.sleep(10)
        stop.set()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - start

        samples.sort()
        n = len(samples)
        p50 = samples[n // 2]
        p95 = samples[int(n * 0.95)]
        p99 = samples[int(n * 0.99)]
        p999 = samples[int(n * 0.999)]
        print(f"requests={n} throughput={n / elapsed:.0f}/s")
        print(f"p50={p50:.2f}ms p95={p95:.2f}ms p99={p99:.2f}ms "
              f"p99.9={p999:.2f}ms max={samples[-1]:.2f}ms")
        state = QuotaStore(db).get("q")
        print("persisted used:", state["used"], "matches requests:",
              state["used"] == n)
    finally:
        for proc in procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
        for proc in procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)


if __name__ == "__main__":
    main()
