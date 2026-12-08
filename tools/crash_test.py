"""Crash/recovery acceptance test.

Runs the durable record service, hammers it with concurrent writers, kills
the process with SIGKILL at random points (including an idle kill), restarts
it, and verifies every acknowledged record comes back.  Recovery time is
measured separately and must stay within the configured budget.

Exit code is non-zero if any acknowledged record is ever lost.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import http.client
import urllib.request
import urllib.error


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Client:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    def wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.time() + timeout
        last_error: Exception | None = None
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(
                    f"{self.base_url}/healthz", timeout=1
                ) as response:
                    if response.status == 200:
                        return
            except OSError as exc:
                last_error = exc
            time.sleep(0.05)
        raise RuntimeError(f"service did not become ready: {last_error}")

    def post(self, payload: bytes) -> int:
        request = urllib.request.Request(
            f"{self.base_url}/records", data=payload, method="POST"
        )
        with urllib.request.urlopen(request, timeout=15) as response:
            return json.loads(response.read())["id"]

    def all_ids(self) -> set[int]:
        with urllib.request.urlopen(
            f"{self.base_url}/records", timeout=30
        ) as response:
            return {
                json.loads(line)["id"]
                for line in response.read().decode().strip().splitlines()
            }

    def stats(self) -> dict:
        with urllib.request.urlopen(
            f"{self.base_url}/stats", timeout=10
        ) as response:
            return json.loads(response.read())


def start_server(data_dir: str, port: int) -> subprocess.Popen:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "durlog.server",
            "--data-dir",
            data_dir,
            "--port",
            str(port),
        ],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )


def hard_kill(proc: subprocess.Popen) -> None:
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=15)
    if proc.stdout:
        proc.stdout.close()


class Writer(threading.Thread):
    def __init__(self, client: Client, writer_id: int, stop_at: float) -> None:
        super().__init__(daemon=True)
        self.client = client
        self.writer_id = writer_id
        self.stop_at = stop_at
        self.acked: set[int] = set()
        self.errors = 0

    def run(self) -> None:
        sequence = 0
        while time.time() < self.stop_at:
            payload = f"w{self.writer_id}-{sequence}".encode()
            try:
                self.acked.add(self.client.post(payload))
            except (
                OSError,
                urllib.error.URLError,
                http.client.IncompleteRead,
                http.client.HTTPException,
            ):
                # Connection refused/reset during the kill window: the record
                # was never acknowledged, so losing it is acceptable.
                self.errors += 1
            sequence += 1


def run_round(
    data_dir: str,
    port: int,
    round_index: int,
    duration: float,
    writers: int,
    idle_kill: bool,
) -> dict:
    proc = start_server(data_dir, port)
    client = Client(f"http://127.0.0.1:{port}")
    try:
        client.wait_ready()

        stop_at = time.time() + duration
        threads = [
            Writer(client, writer_id, stop_at)
            for writer_id in range(writers)
        ]
        for thread in threads:
            thread.start()

        if idle_kill:
            for thread in threads:
                thread.join()
            time.sleep(0.2)
        else:
            time.sleep(random.uniform(duration * 0.2, duration))

        hard_kill(proc)
        for thread in threads:
            thread.join(timeout=5)
        acknowledged = set().union(*(thread.acked for thread in threads))

        # Restart and measure recovery until the service accepts traffic.
        recovery_start = time.time()
        proc = start_server(data_dir, port)
        client.wait_ready(timeout=20.0)
        recovery_seconds = time.time() - recovery_start

        recovered = client.all_ids()
        missing = acknowledged - recovered
        result = {
            "round": round_index,
            "idle_kill": idle_kill,
            "acknowledged": len(acknowledged),
            "recovered_total": len(recovered),
            "missing": sorted(missing),
            "recovery_seconds": round(recovery_seconds, 3),
        }
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return result
    finally:
        if proc.poll() is None:
            hard_kill(proc)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", help="defaults to a temp directory")
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--duration", type=float, default=2.0,
                        help="seconds of sustained writes per round")
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--recovery-budget", type=float, default=20.0)
    parser.add_argument("--seed", type=int, default=20261209)
    args = parser.parse_args()

    random.seed(args.seed)
    created_temp = args.data_dir is None
    data_dir = args.data_dir or tempfile.mkdtemp(prefix="durlog-crash-")
    os.makedirs(data_dir, exist_ok=True)
    port = free_port()

    results = []
    try:
        for round_index in range(args.rounds):
            # At least one round kills the idle process after writers stop.
            idle_kill = round_index == args.rounds - 1
            results.append(
                run_round(
                    data_dir,
                    port,
                    round_index,
                    args.duration,
                    args.writers,
                    idle_kill,
                )
            )

        total_acked = sum(item["acknowledged"] for item in results)
        total_missing = sum(len(item["missing"]) for item in results)
        worst_recovery = max(item["recovery_seconds"] for item in results)
        summary = {
            "rounds": len(results),
            "total_acknowledged": total_acked,
            "total_missing": total_missing,
            "worst_recovery_seconds": worst_recovery,
            "recovery_budget_seconds": args.recovery_budget,
            "passed": (
                total_missing == 0
                and worst_recovery <= args.recovery_budget
            ),
        }
        print("SUMMARY " + json.dumps(summary, ensure_ascii=False), flush=True)
        return 0 if summary["passed"] else 1
    finally:
        if created_temp:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
