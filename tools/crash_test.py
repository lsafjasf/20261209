"""Kill a writer with SIGKILL, reopen the store, verify every acknowledged key."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from gateway.store import ObjectStore


def payload_for(key: str, size: int) -> bytes:
    seed = hashlib.sha256(key.encode()).digest()
    return (seed * ((size // len(seed)) + 1))[:size]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--acks", type=int, default=25)
    parser.add_argument("--object-size", type=int, default=70_001)
    parser.add_argument("--seed", type=int, default=20261209)
    return parser.parse_args()


def run_round(args: argparse.Namespace, round_index: int) -> dict:
    temp = tempfile.TemporaryDirectory(prefix=f"slowgw-crash-{round_index}-")
    child = subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).with_name("crash_child.py")),
            "--data-dir",
            temp.name,
            "--object-size",
            str(args.object_size),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    acknowledged: list[dict] = []
    try:
        assert child.stdout is not None
        while len(acknowledged) < args.acks:
            line = child.stdout.readline()
            if not line:
                break
            acknowledged.append(json.loads(line))
        time.sleep(random.uniform(0.0, 0.01))
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        if child.stdout is not None:
            child.stdout.close()
        if child.stderr is not None:
            stderr = child.stderr.read()
            child.stderr.close()
        else:
            stderr = ""
    store = ObjectStore(temp.name, chunk_size=4096)
    missing: list[str] = []
    corrupt: list[str] = []
    for item in acknowledged:
        key = item["key"]
        expected = payload_for(key, args.object_size)
        try:
            got = store.read(key)
        except Exception:
            missing.append(key)
            continue
        if hashlib.sha256(got).hexdigest() != item["sha256"] or len(got) != item["size"]:
            corrupt.append(key)
    recovered = store.stats()["recovered_objects"]
    store.close()
    temp.cleanup()
    return {
        "round": round_index,
        "acknowledged": len(acknowledged),
        "recovered_total": recovered,
        "missing": missing,
        "corrupt": corrupt,
        "child_stderr": stderr.strip()[-200:],
        "passed": not missing and not corrupt,
    }


def main() -> int:
    args = parse_args()
    random.seed(args.seed)
    results = [run_round(args, index) for index in range(args.rounds)]
    for result in results:
        print(json.dumps(result, sort_keys=True))
    passed = all(result["passed"] for result in results)
    print(
        "SUMMARY "
        + json.dumps(
            {
                "rounds": len(results),
                "total_acknowledged": sum(
                    result["acknowledged"] for result in results
                ),
                "total_missing": sum(
                    len(result["missing"]) for result in results
                ),
                "total_corrupt": sum(
                    len(result["corrupt"]) for result in results
                ),
                "passed": passed,
            },
            sort_keys=True,
        )
    )
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
