"""1 GiB apply/rollback benchmark for dpatch.

Measures wall time, child-process peak RSS, patch ratio, byte-exact output,
and rollback. Scratch data is written next to the repository by default.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from dpatch import apply_patch, create_patch, hash_file, rollback_patch

LIMIT_SECONDS = 60.0
LIMIT_RSS_KB = 256 * 1024


def _rss_kb(pid: int) -> int:
    try:
        with open(f"/proc/{pid}/status", encoding="ascii") as stream:
            for line in stream:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (FileNotFoundError, PermissionError, ValueError):
        pass
    return 0


class RssMonitor(threading.Thread):
    def __init__(self, proc: subprocess.Popen):
        super().__init__(daemon=True)
        self.proc = proc
        self.peak = 0
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            self.peak = max(self.peak, _rss_kb(self.proc.pid))
            time.sleep(0.005)

    def finish(self) -> int:
        self.stop.set()
        self.join()
        self.peak = max(self.peak, _rss_kb(self.proc.pid))
        return self.peak


def _make_files(root: Path, size: int, edits: int, block: int,
                seed: int) -> None:
    rng = random.Random(seed)
    blocks = max(1, size // block)
    edit_offsets = {
        rng.randrange(0, blocks) * block for _ in range(edits)
    }
    remaining = size
    with open(root / "base.bin", "wb") as base:
        while remaining:
            n = min(4 << 20, remaining)
            data = rng.randbytes(n)
            base.write(data)
            remaining -= n
    shutil.copyfile(root / "base.bin", root / "target.bin")
    with open(root / "target.bin", "r+b") as target:
        for offset in edit_offsets:
            length = min(block, size - offset)
            target.seek(offset)
            target.write(rng.randbytes(length))


def run(size: int, edits: int, block: int, workdir: Path) -> dict:
    root = workdir
    root.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    _make_files(root, size, edits, block, seed=20261209)
    setup_s = time.perf_counter() - started

    make_start = time.perf_counter()
    header, digest, patch_size = create_patch(
        root / "base.bin", root / "target.bin", root / "change.dpatch", block
    )
    make_s = time.perf_counter() - make_start
    expected = header.target_sha256
    before = header.base_sha256

    command = [
        sys.executable, "-m", "dpatch", "apply",
        str(root / "base.bin"), str(root / "change.dpatch"),
    ]
    wall_start = time.perf_counter()
    proc = subprocess.Popen(
        command,
        cwd=Path(__file__).resolve().parent,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    monitor = RssMonitor(proc)
    monitor.start()
    stdout, stderr = proc.communicate()
    apply_wall = time.perf_counter() - wall_start
    peak_rss = monitor.finish()
    if proc.returncode != 0:
        raise RuntimeError(f"apply failed: {stderr}")
    result = json.loads(stdout)
    actual_size, actual = hash_file(root / "base.bin")
    byte_exact = actual_size == header.target_size and actual == expected

    rollback_start = time.perf_counter()
    rollback = rollback_patch(root / "base.bin", root / "change.dpatch")
    rollback_s = time.perf_counter() - rollback_start
    restored_size, restored = hash_file(root / "base.bin")
    restored_exact = restored_size == header.base_size and restored == before

    checks = {
        "time_under_60s": apply_wall <= LIMIT_SECONDS,
        "rss_under_256mib": peak_rss <= LIMIT_RSS_KB,
        "byte_exact": byte_exact,
        "rollback_exact": restored_exact,
    }
    return {
        "size_bytes": size,
        "edits": edits,
        "block_size": block,
        "limits": {"time_s": LIMIT_SECONDS, "rss_kb": LIMIT_RSS_KB},
        "setup_s": setup_s,
        "make_s": make_s,
        "patch_bytes": patch_size,
        "patch_ratio_of_file": patch_size / max(1, size),
        "apply_wall_s": apply_wall,
        "apply_internal_s": result["elapsed_seconds"],
        "apply_vm_hwm_kb": peak_rss,
        "apply_status": result["status"],
        "apply_temporary_mode": result["temporary_mode"],
        "apply_byte_exact": byte_exact,
        "expected_sha256": expected,
        "actual_sha256": actual,
        "rollback": {
            "wall_s": rollback_s,
            "status": rollback.status,
            "restored_byte_exact": restored_exact,
        },
        "checks": checks,
        "all_limits_ok": all(checks.values()),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--size", type=int, default=1024 ** 3)
    parser.add_argument("--edits", type=int, default=8)
    parser.add_argument("--block-size", type=int, default=4096)
    parser.add_argument("--workdir")
    parser.add_argument("--out", default="artifacts/benchmark-1gb.json")
    args = parser.parse_args()
    workdir = Path(args.workdir or tempfile.mkdtemp(
        prefix=".benchtmp-", dir=Path(__file__).resolve().parent
    ))
    try:
        report = run(args.size, args.edits, args.block_size, workdir)
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        return 0 if report["all_limits_ok"] else 1
    finally:
        if args.workdir is None:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
