import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.request


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ServerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.port = _free_port()
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "durlog.server",
                "--data-dir",
                self.tmp.name,
                "--port",
                str(self.port),
            ],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self._wait_ready()

    def tearDown(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.tmp.cleanup()

    def _url(self, path: str) -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def _wait_ready(self, timeout: float = 10.0) -> None:
        deadline = time.time() + timeout
        last_error = None
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(self._url("/healthz"), timeout=1) as r:
                    if r.status == 200:
                        return
            except OSError as exc:
                last_error = exc
            time.sleep(0.05)
        output = self.proc.stdout.read() if self.proc.stdout else ""
        raise RuntimeError(f"server not ready: {last_error}\n{output}")

    def _post(self, payload: bytes) -> int:
        request = urllib.request.Request(
            self._url("/records"), data=payload, method="POST"
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.loads(response.read())["id"]

    def test_post_then_scan_and_get(self):
        ids = [self._post(f"http-record-{i}".encode()) for i in range(25)]
        self.assertEqual(ids, list(range(25)))

        with urllib.request.urlopen(self._url("/records"), timeout=10) as r:
            lines = [
                json.loads(line)
                for line in r.read().decode().strip().splitlines()
            ]
        self.assertEqual([item["id"] for item in lines], list(range(25)))
        self.assertEqual(lines[7]["data"], "http-record-7")

        with urllib.request.urlopen(self._url("/records/12"), timeout=10) as r:
            self.assertEqual(json.loads(r.read())["data"], "http-record-12")

    def test_sigkill_acks_all_survive_restart(self):
        acknowledged: set[int] = set()
        for i in range(120):
            acknowledged.add(self._post(f"durable-{i}".encode()))

        # Hard kill: no graceful shutdown path is allowed to run.
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)
        if self.proc.stdout:
            self.proc.stdout.close()

        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "durlog.server",
                "--data-dir",
                self.tmp.name,
                "--port",
                str(self.port),
            ],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self._wait_ready()

        with urllib.request.urlopen(self._url("/records"), timeout=10) as r:
            recovered = {
                json.loads(line)["id"]
                for line in r.read().decode().strip().splitlines()
            }
        self.assertTrue(acknowledged.issubset(recovered))
        self.assertEqual(len(acknowledged - recovered), 0)

        with urllib.request.urlopen(self._url("/stats"), timeout=10) as r:
            stats = json.loads(r.read())
        self.assertGreaterEqual(stats["record_count"], len(acknowledged))


if __name__ == "__main__":
    unittest.main()
