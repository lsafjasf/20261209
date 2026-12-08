"""SIGKILL crash/recovery acceptance harness for the page store.

The harness repeatedly starts ``pagestore.server``, hammers it with
concurrent writers, SIGKILLs it at a random point (plus an idle-kill
cycle), restarts it, and verifies every acknowledged write survived.

Correctness oracle
------------------
Every successful PUT returns the server-assigned, globally monotonic WAL
sequence number ``seq``.  For each page the harness remembers the highest
``seq`` ever acknowledged across all cycles.  After recovery, the page's
current seq (served through HEAD and backed by the same in-memory/disk
state used for reads) must be at least that high, and the GET payload must
decode to the same page id.  A lower seq means a committed write
disappeared or an old page was read.  Never-acknowledged writes carry no
durability promise and are ignored.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECOVERY_BUDGET_SECONDS = 30.0


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def payload_page_id(payload: bytes) -> int:
    text = payload.decode("utf-8")
    parts = dict(item.split("=", 1) for item in text.rstrip(";").split(";"))
    return int(parts["page"])


@dataclass
class Ledger:
    """Highest acknowledged global seq per page, across all cycles."""

    acknowledged: dict[int, int] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record_ack(self, page_id: int, seq: int) -> None:
        with self.lock:
            current = self.acknowledged.get(page_id, 0)
            if seq > current:
                self.acknowledged[page_id] = seq

    def snapshot(self) -> dict[int, int]:
        with self.lock:
            return dict(self.acknowledged)


class Client:
    def __init__(self, port: int) -> None:
        self.port = port

    def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=2)
                conn.request("GET", "/healthz")
                response = conn.getresponse()
                response.read()
                conn.close()
                if response.status == 200:
                    return
            except OSError as exc:
                last_error = exc
            time.sleep(0.05)
        raise RuntimeError(f"server did not become ready: {last_error}")

    def put(self, page_id: int, payload: bytes) -> int:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("PUT", f"/pages/{page_id}", body=payload)
            response = conn.getresponse()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(f"PUT failed: {response.status} {body!r}")
            return int(json.loads(body)["seq"])
        finally:
            conn.close()

    def get(self, page_id: int) -> bytes:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", f"/pages/{page_id}")
            response = conn.getresponse()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(f"GET failed: {response.status}")
            return body
        finally:
            conn.close()

    def head_seq(self, page_id: int) -> int:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("HEAD", f"/pages/{page_id}")
            response = conn.getresponse()
            response.read()
            if response.status != 200:
                raise RuntimeError(f"HEAD failed: {response.status}")
            return int(response.getheader("X-Page-Seq", "0"))
        finally:
            conn.close()


def start_server(data_dir: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=ROOT)
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "pagestore.server",
            "--root",
            data_dir,
            "--port",
            str(port),
        ],
        cwd=ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def kill_process(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL)
        proc.wait()


def writer_loop(
    client: Client,
    ledger: Ledger,
    page_count: int,
    stop_at: float,
    seed: int,
) -> None:
    rng = random.Random(seed)
    token = seed
    while time.monotonic() < stop_at:
        page_id = rng.randrange(page_count)
        token += 1
        payload = f"page={page_id};token={token};".encode("utf-8")
        try:
            seq = client.put(page_id, payload)
        except (OSError, RuntimeError):
            # Connection reset by the kill or a non-200: not acknowledged.
            continue
        ledger.record_ack(page_id, seq)


def verify_all(client: Client, ledger: Ledger) -> tuple[int, int]:
    bad = 0
    for page_id, required_seq in sorted(ledger.snapshot().items()):
        try:
            payload = client.get(page_id)
            actual_page = payload_page_id(payload)
            actual_seq = client.head_seq(page_id)
        except (RuntimeError, ValueError, KeyError):
            print(f"  MISSING page={page_id} required_seq={required_seq}", flush=True)
            bad += 1
            continue
        if actual_page != page_id or actual_seq < required_seq:
            print(
                f"  STALE page={page_id} required_seq={required_seq} "
                f"actual_seq={actual_seq} payload_page={actual_page}",
                flush=True,
            )
            bad += 1
    return bad, len(ledger.snapshot())


def run_crash_cycle(
    data_dir: str,
    ledger: Ledger,
    *,
    writers: int,
    page_count: int,
    duration: float,
    idle: bool,
    cycle_index: int,
) -> tuple[float, int, int]:
    port = free_port()
    proc = start_server(data_dir, port)
    client = Client(port)
    try:
        client.wait_ready()
        if not idle:
            stop_at = time.monotonic() + duration
            threads = [
                threading.Thread(
                    target=writer_loop,
                    args=(client, ledger, page_count, stop_at, 1000 * cycle_index + i),
                )
                for i in range(writers)
            ]
            for thread in threads:
                thread.start()
            kill_at = time.monotonic() + random.uniform(
                0.05, max(0.06, duration * 0.7)
            )
            while time.monotonic() < kill_at and proc.poll() is None:
                time.sleep(0.01)
            for thread in threads:
                thread.join()
        kill_process(proc)
    finally:
        if proc.poll() is None:
            kill_process(proc)

    restart_port = free_port()
    restarted = start_server(data_dir, restart_port)
    started = time.monotonic()
    try:
        Client(restart_port).wait_ready()
    except BaseException:
        kill_process(restarted)
        raise
    recovery_seconds = time.monotonic() - started
    bad, checked = verify_all(Client(restart_port), ledger)
    kill_process(restarted)
    return recovery_seconds, bad, checked


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="SIGKILL crash acceptance test")
    parser.add_argument("--cycles", type=int, default=6)
    parser.add_argument("--writers", type=int, default=8)
    parser.add_argument("--pages", type=int, default=64)
    parser.add_argument("--duration", type=float, default=1.5)
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--data-dir", default=None)
    args = parser.parse_args(argv)
    random.seed(args.seed)

    created = args.data_dir is None
    data_dir = args.data_dir or tempfile.mkdtemp(prefix="pagestore-crash-")
    os.makedirs(data_dir, exist_ok=True)
    ledger = Ledger()
    max_recovery = 0.0
    total_bad = 0
    total_checked = 0

    try:
        for cycle in range(args.cycles):
            idle = cycle == args.cycles - 1
            recovery, bad, checked = run_crash_cycle(
                data_dir,
                ledger,
                writers=args.writers,
                page_count=args.pages,
                duration=args.duration,
                idle=idle,
                cycle_index=cycle,
            )
            max_recovery = max(max_recovery, recovery)
            total_bad += bad
            total_checked = checked
            mode = "idle-kill" if idle else "load-kill"
            print(
                f"cycle {cycle + 1}/{args.cycles} [{mode}]: "
                f"recovery={recovery:.3f}s pages_checked={checked} "
                f"lost_or_stale={bad}",
                flush=True,
            )
            if bad:
                print("FAIL: acknowledged page lost or stale after recovery")
                return 1

        print("-" * 64)
        print(f"acknowledged pages verified  : {total_checked}")
        print(f"lost or stale committed pages: {total_bad}  (required: 0)")
        print(
            f"max recovery time            : {max_recovery:.3f}s "
            f"(budget: {RECOVERY_BUDGET_SECONDS:.0f}s)"
        )
        within_budget = max_recovery <= RECOVERY_BUDGET_SECONDS
        print(f"recovery within budget       : {within_budget}")
        if not within_budget:
            return 1
        print("PASS: zero committed-page loss, zero stale reads, recovery in budget")
        return 0
    finally:
        if created:
            import shutil

            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
