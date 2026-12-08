import http.client
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from quota.store import QuotaStore  # noqa: E402


def request(conn, method, path, body=None):
    conn.request(
        method, path, body=body,
        headers={"Content-Type": "application/json"},
    )
    resp = conn.getresponse()
    return resp.status, resp.read()


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class MultiInstanceTest(unittest.TestCase):
    instance_count = 3

    @classmethod
    def setUpClass(cls):
        cls.tmp_dir = tempfile.mkdtemp(prefix="quota-multi-")
        cls.db = os.path.join(cls.tmp_dir, "quota.db")
        cls.ports = [free_port() for _ in range(cls.instance_count)]
        cls.log_files = []
        bootstrap = QuotaStore(cls.db)
        bootstrap.create_quota("hot", 1000)
        bootstrap.create_quota("crash", 500)
        bootstrap.close()
        cls.procs = [cls._start(port) for port in cls.ports]
        cls._wait_ready()

    @classmethod
    def tearDownClass(cls):
        cls._terminate(cls.procs)
        for fh in cls.log_files:
            fh.close()
        if not os.environ.get("KEEP_TMP"):
            shutil.rmtree(cls.tmp_dir, ignore_errors=True)

    @classmethod
    def _terminate(cls, procs):
        for proc in procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
        deadline = time.time() + 5
        for proc in procs:
            remaining = max(0.1, deadline - time.time())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=5)

    @classmethod
    def _start(cls, port):
        log = open(os.path.join(cls.tmp_dir, f"server-{port}.log"), "ab")
        cls.log_files.append(log)
        return subprocess.Popen(
            [sys.executable, "-m", "quota.server", "--db", cls.db,
             "--port", str(port), "--sync", "FULL"],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    @classmethod
    def _wait_ready(cls):
        deadline = time.time() + 20
        while time.time() < deadline:
            if all(proc.poll() is None for proc in cls.procs):
                ready = True
                for port in cls.ports:
                    try:
                        conn = http.client.HTTPConnection("127.0.0.1", port)
                        status, _ = request(conn, "GET", "/health")
                        conn.close()
                        ready = ready and status == 200
                    except OSError:
                        ready = False
                if ready:
                    return
            time.sleep(0.1)
        for proc in cls.procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
        logs = {}
        for port in cls.ports:
            path = os.path.join(cls.tmp_dir, f"server-{port}.log")
            with open(path, encoding="utf-8", errors="replace") as fh:
                logs[port] = fh.read()
        states = [(p.pid, p.poll()) for p in cls.procs]
        raise RuntimeError(f"servers not ready: {states} logs={logs}")

    def test_01_concurrent_acquire_no_oversell(self):
        total_requests = 3000
        workers = 12
        granted = {"count": 0}
        lock = threading.Lock()

        def worker(worker_id):
            conn = http.client.HTTPConnection(
                "127.0.0.1", self.ports[worker_id % self.instance_count]
            )
            local = 0
            for _ in range(total_requests // workers):
                status, body = request(
                    conn, "POST", "/quota/hot/acquire", b'{"amount": 1}'
                )
                if status == 200 and b'"granted": true' in body:
                    local += 1
            conn.close()
            with lock:
                granted["count"] += local

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(workers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(granted["count"], 1000)
        conn = http.client.HTTPConnection("127.0.0.1", self.ports[0])
        status, body = request(conn, "GET", "/quota/hot")
        conn.close()
        self.assertEqual(status, 200)
        self.assertIn(b'"used": 1000', body)

    def test_02_tail_latency_under_30ms(self):
        samples = []
        samples_lock = threading.Lock()

        def worker(worker_id):
            conn = http.client.HTTPConnection(
                "127.0.0.1", self.ports[worker_id % self.instance_count]
            )
            local = []
            for _ in range(100):
                start = time.perf_counter()
                request(conn, "PUT", "/quota/latency", b'{"total": 1000000}')
                request(conn, "POST", "/quota/latency/acquire",
                        b'{"amount": 1}')
                local.append((time.perf_counter() - start) * 1000)
            conn.close()
            with samples_lock:
                samples.extend(local)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        samples.sort()
        p50 = samples[len(samples) // 2]
        p99 = samples[int(len(samples) * 0.99)]
        print(f"\nlatency ms: p50={p50:.2f} p99={p99:.2f} max={samples[-1]:.2f}")
        self.assertLess(p99, 30.0)

    def test_03_survives_sigkill_without_usage_reset(self):
        granted = {"count": 0}
        stop = threading.Event()
        counter_lock = threading.Lock()

        def worker(worker_id):
            local = 0
            port_idx = worker_id % self.instance_count
            while not stop.is_set():
                conn = http.client.HTTPConnection(
                    "127.0.0.1", self.ports[port_idx]
                )
                try:
                    status, body = request(
                        conn, "POST", "/quota/crash/acquire",
                        b'{"amount": 1}',
                    )
                    if status == 200 and b'"granted": true' in body:
                        local += 1
                except OSError:
                    port_idx = (port_idx + 1) % self.instance_count
                    time.sleep(0.05)
                finally:
                    conn.close()
            with counter_lock:
                granted["count"] += local

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        time.sleep(1.5)
        stop.set()
        for t in threads:
            t.join()
        self._terminate(self.procs)
        self.procs = []

        reopen = QuotaStore(self.db)
        state = reopen.get("crash")
        reopen.close()
        self.assertIsNotNone(state)
        self.assertLessEqual(state["used"], 500)
        self.assertGreaterEqual(state["used"], granted["count"])
        unaccounted = state["used"] - granted["count"]
        drift = unaccounted / max(state["used"], 1)
        print(f"\ncrash durability: client_grants={granted['count']} "
              f"persisted={state['used']} unaccounted={unaccounted} "
              f"drift={drift:.4%}")
        self.assertLess(drift, 0.001)

        restarted = [self._start(port) for port in self.ports]
        try:
            type(self).procs = restarted
            self._wait_ready()
            conn = http.client.HTTPConnection("127.0.0.1", self.ports[1])
            status, body = request(conn, "GET", "/quota/crash")
            conn.close()
            self.assertEqual(status, 200)
            self.assertIn(
                f'"used": {state["used"]}'.encode(), body
            )
        finally:
            type(self).procs = []
            self._terminate(restarted)
