#!/usr/bin/env python3
"""Reproducible crash / restart / no-leftover demonstration.

Runs the real CLI as a subprocess and simulates process death two ways:

1. deterministic kill at selected RCF frame boundaries via the
   ``CONVTOOL_FAULT_AFTER_FRAME`` test seam (hard ``os._exit``, same disk
   state as SIGKILL);
2. real ``SIGKILL`` at a random delay while a larger conversion is running.

After every crash it restarts the conversion (or runs ``convtool recover``),
then checks the result with the type-strict verifier and asserts the output
directory contains no ``*.convstage`` / ``*.convlock`` residue.

Usage:

    python3 tools/crash_demo.py [--workdir DIR] [--keep]

Exit code 0 means every crash scenario recovered losslessly and cleanly.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from convtool.convert import verify_lossless  # noqa: E402


def build_fixture(path: str, records: int) -> None:
    random.seed(11)
    with open(path, "w", encoding="utf-8") as handle:
        for i in range(records):
            record = {
                "id": i,
                "tenant": f"t-{i % 32}",
                "null": None if i % 4 == 0 else f"n{i}",
                "types": {"i": i, "f": i / 3.0, "b": i % 2 == 0, "big": 10 ** 50 + i},
                "x-unknown-ext": {"seq": i, "tags": [f"k{j}" for j in range(3)]},
                "pad": "q" * 160,
            }
            handle.write(json.dumps(record, ensure_ascii=True) + "\n")


def run_cli(workdir: str, *args: str, env_extra: dict[str, str] | None = None):
    env = dict(os.environ, PYTHONPATH=REPO_ROOT)
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, "-m", "convtool", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )


def assert_clean(workdir: str, dst: str) -> list[str]:
    leftovers = [
        name
        for name in os.listdir(workdir)
        if name.endswith((".convstage", ".convlock"))
    ]
    if leftovers:
        raise AssertionError(f"leftover artifacts: {leftovers}")
    result = verify_lossless(os.path.join(workdir, "in.jsonl"), dst)
    if not result.ok:
        raise AssertionError(f"lossless verify failed: {result.mismatches[:3]}")
    return leftovers


def frame_matrix(workdir: str, failures: list[str]) -> int:
    src = os.path.join(workdir, "in.jsonl")
    dst = os.path.join(workdir, "frame.rcf")
    checked = 0
    for frame in (0, 1, 2, 5, 10):
        for name in list(os.listdir(workdir)):
            if name.startswith("frame.rcf"):
                os.remove(os.path.join(workdir, name))
        crashed = run_cli(
            workdir, "convert", src, dst, "--chunk-bytes", "8192",
            env_extra={"CONVTOOL_FAULT_AFTER_FRAME": str(frame)},
        )
        if crashed.returncode == 0:
            continue  # fixture had fewer frames than the seam index
        if crashed.returncode != 137:
            failures.append(f"frame-{frame}: fault run rc={crashed.returncode} {crashed.stderr}")
            continue
        if not os.path.exists(dst + ".convstage") or os.path.exists(dst):
            failures.append(f"frame-{frame}: bad crash artifact state")
            continue
        restarted = run_cli(workdir, "convert", src, dst, "--chunk-bytes", "8192")
        if restarted.returncode != 0:
            failures.append(f"frame-{frame}: restart failed: {restarted.stderr}")
            continue
        try:
            assert_clean(workdir, dst)
            checked += 1
            print(f"  frame boundary {frame}: crashed -> resumed -> lossless, clean")
        except AssertionError as exc:
            failures.append(f"frame-{frame}: {exc}")
    return checked


def recover_scenario(workdir: str, failures: list[str]) -> None:
    src = os.path.join(workdir, "in.jsonl")
    dst = os.path.join(workdir, "recover.rcf")
    crashed = run_cli(
        workdir, "convert", src, dst, "--chunk-bytes", "8192",
        env_extra={"CONVTOOL_FAULT_AFTER_END": "1"},
    )
    if crashed.returncode != 137:
        failures.append(f"after-end crash rc={crashed.returncode}: {crashed.stderr}")
        return
    recovered = run_cli(workdir, "recover", workdir)
    if recovered.returncode != 0 or "published-complete" not in recovered.stdout:
        failures.append(f"recover did not publish complete stage: {recovered.stdout} {recovered.stderr}")
        return
    try:
        assert_clean(workdir, dst)
        print("  crash after End frame -> recover published stage -> lossless, clean")
    except AssertionError as exc:
        failures.append(str(exc))


def sigkill_scenario(workdir: str, failures: list[str]) -> None:
    src = os.path.join(workdir, "big.jsonl")
    build_fixture(src, 20000)
    dst = os.path.join(workdir, "big.rcf")
    env = dict(os.environ, PYTHONPATH=REPO_ROOT)
    proc = subprocess.Popen(
        [sys.executable, "-m", "convtool", "convert", src, dst, "--chunk-bytes", "131072"],
        cwd=REPO_ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    time.sleep(random.uniform(0.05, 0.25))
    if proc.poll() is None:
        proc.kill()
        proc.wait(timeout=10)
    if proc.stdout:
        proc.stdout.close()
    if proc.stderr:
        proc.stderr.close()
    if not os.path.exists(dst):
        restarted = run_cli(workdir, "convert", src, dst, "--chunk-bytes", "131072")
        if restarted.returncode != 0:
            failures.append(f"sigkill restart failed: {restarted.stderr}")
            return
    try:
        leftovers = [n for n in os.listdir(workdir) if n.startswith("big.rcf.")]
        if leftovers:
            raise AssertionError(f"leftovers {leftovers}")
        result = verify_lossless(src, dst)
        if not result.ok:
            raise AssertionError(result.mismatches[:3])
        print("  random SIGKILL -> restart -> lossless, clean")
    except AssertionError as exc:
        failures.append(f"sigkill: {exc}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    owned = args.workdir is None
    workdir = args.workdir or tempfile.mkdtemp(prefix="convtool-crash-")
    os.makedirs(workdir, exist_ok=True)
    print(f"[crash-demo] workspace: {workdir}")

    failures: list[str] = []
    build_fixture(os.path.join(workdir, "in.jsonl"), 2000)
    print("[crash-demo] frame-boundary matrix")
    checked = frame_matrix(workdir, failures)
    print("[crash-demo] recover (complete stage)")
    recover_scenario(workdir, failures)
    print("[crash-demo] random SIGKILL")
    sigkill_scenario(workdir, failures)

    if failures:
        print("[crash-demo] FAILURES:")
        for item in failures:
            print(f"  - {item}")
        return 1
    print(f"[crash-demo] PASS: {checked} frame-boundary restarts plus recover and SIGKILL scenarios")
    if owned and not args.keep:
        import shutil

        shutil.rmtree(workdir, ignore_errors=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
