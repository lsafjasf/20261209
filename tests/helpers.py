"""Shared helpers for the partition log recovery test suite."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from partitionlog.framing import encode_frame
from partitionlog.recovery import recover_log

REPO_ROOT = Path(__file__).resolve().parents[1]
LOG_FILENAME = "partition.log"


@contextmanager
def temporary_partition():
    """Yield a fresh partition directory that is removed afterwards."""
    with tempfile.TemporaryDirectory(prefix="plog-test-") as directory:
        yield Path(directory)


def log_path(directory: Path) -> Path:
    return Path(directory) / LOG_FILENAME


def write_raw_frame(directory: Path, frame_seq: int, first_seq: int, records: list[bytes]) -> bytes:
    """Append a correctly encoded frame (bypassing the writer)."""
    frame = encode_frame(frame_seq, first_seq, records)
    with open(log_path(directory), "ab") as handle:
        handle.write(frame)
        handle.flush()
        os.fsync(handle.fileno())
    return frame


def append_good_frames(directory: Path, frame_count: int, records_per_frame: int = 1,
                       payload: bytes = b"x") -> None:
    """Build a contiguous log with ``frame_count`` frames."""
    first_seq = 1
    for frame_seq in range(1, frame_count + 1):
        records = [payload + f"-{frame_seq}-{i}".encode() for i in range(records_per_frame)]
        write_raw_frame(directory, frame_seq, first_seq, records)
        first_seq += records_per_frame


def truncate_last_frame(directory: Path, cut_bytes: int) -> int:
    """Truncate ``cut_bytes`` from the end of the log file."""
    path = log_path(directory)
    size = path.stat().st_size
    new_size = max(0, size - cut_bytes)
    with open(path, "r+b") as handle:
        handle.truncate(new_size)
        handle.flush()
        os.fsync(handle.fileno())
    return new_size


def recovery_contracts(directory: Path):
    report = recover_log(log_path(directory), repair=True, strict=True)
    return report


def spawn_worker(directory: Path, *args: str, ready_file: Path | None = None) -> subprocess.Popen:
    cmd = [
        sys.executable,
        "-m",
        "partitionlog.crash_tool",
        "append",
        "--dir",
        str(directory),
        *args,
    ]
    if ready_file is not None:
        cmd += ["--ready-file", str(ready_file)]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.Popen(
        cmd,
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def wait_for_line(ready_file: Path, marker: str, timeout: float = 30.0) -> list[str]:
    """Wait until ``marker`` appears in the ready file; return all lines."""
    deadline = time.monotonic() + timeout
    lines: list[str] = []
    while time.monotonic() < deadline:
        if ready_file.exists():
            lines = ready_file.read_text(encoding="utf-8").splitlines()
            if any(marker in line for line in lines):
                return lines
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {marker!r}; lines={lines}")


def run_try_open(directory: Path, *, hold: float = 0.0, timeout: float = 20.0) -> subprocess.CompletedProcess:
    cmd = [
        sys.executable,
        "-m",
        "partitionlog.crash_tool",
        "try-open",
        "--dir",
        str(directory),
    ]
    if hold:
        cmd += ["--hold-seconds", str(hold)]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def read_json(path: Path):
    return json.loads(Path(path).read_text(encoding="utf-8"))
