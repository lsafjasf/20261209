"""Run a short demonstration of the four release contracts."""

from __future__ import annotations

import hashlib
import os
import statistics
import tempfile
import threading
import time

from saferelease import ReleaseManager
from saferelease.fsutil import remove_tree

FILES = 64
SIZE = 64 * 1024


def payload(marker: str, name: str, size: int = SIZE) -> bytes:
    header = f"{marker}|{name}|".encode()
    seed = hashlib.sha256(header).digest()
    return header + (seed * (size // len(seed) + 1))[: size - len(header)]


def source(marker: str) -> dict[str, bytes]:
    return {
        f"file-{index:04d}.dat": payload(marker, f"file-{index:04d}")
        for index in range(FILES)
    }


def read_marker(data: bytes) -> str:
    return data.split(b"|", 1)[0].decode()


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        print("== atomic visibility ==")
        manager = ReleaseManager(
            os.path.join(tmp, "visibility-store"),
            retain_versions=2,
            auto_gc=False,
            sync=True,
        )
        source_a = source("A")
        source_b = source("B")
        manager.publish(source_a)
        manager.gc()

        stop = threading.Event()
        mixed: list[str] = []
        snapshots = [0]
        lock = threading.Lock()

        def publisher() -> None:
            current = source_b
            while not stop.is_set():
                manager.publish(current)
                current = source_a if current is source_b else source_b

        def reader() -> None:
            while not stop.is_set():
                with manager.snapshot() as snap:
                    markers = {
                        read_marker(snap.read(name)) for name in snap.iter_files()
                    }
                    if len(markers) != 1:
                        with lock:
                            mixed.append(str(sorted(markers)))
                    with lock:
                        snapshots[0] += 1

        threads = [threading.Thread(target=publisher)]
        threads += [threading.Thread(target=reader) for _ in range(6)]
        for thread in threads:
            thread.start()
        time.sleep(1.5)
        stop.set()
        for thread in threads:
            thread.join(timeout=5)
        manager.gc()

        print("atomic mixed snapshots:", len(mixed))
        print("consistent snapshots:", snapshots[0])
        print(f"last switch: {manager.last_switch_seconds * 1e3:.3f} ms")
        manager.close()

        print()
        print("== disk sharing and rollback ==")
        manager = ReleaseManager(
            os.path.join(tmp, "incremental-store"),
            retain_versions=2,
            auto_gc=False,
            sync=True,
        )
        base = source("BASE")
        manager.publish(base)
        previous_source = dict(base)
        for index in range(4):
            name = f"file-{index:04d}.dat"
            previous_source[name] = payload("PREV", name)
        manager.publish(previous_source)
        current_source = dict(previous_source)
        for index in range(4, 8):
            name = f"file-{index:04d}.dat"
            current_source[name] = payload("CURR", name)
        manager.publish(current_source)
        manager.gc()

        second = manager.current()
        disk = manager.disk_stats()
        print(
            "disk overhead: "
            f"{disk.extra_bytes / 1024 / 1024:.2f} MiB "
            f"({disk.extra_ratio * 100:.2f}% of current payload)"
        )

        # Roll back to the previous incremental version with a slow rebuild.
        previous = manager.releases()[1]
        remove_tree(str(manager._version_dir(previous.version)))
        original = manager._rebuild_version

        def slow_rebuild(version: str, *, timeout: float) -> str:
            time.sleep(1.0)
            return original(version, timeout=timeout)

        manager._rebuild_version = slow_rebuild  # type: ignore[method-assign]
        stop.clear()
        gaps: list[float] = []

        def rollback_reader() -> None:
            last = time.perf_counter()
            while not stop.is_set():
                with manager.snapshot() as snap:
                    read_marker(snap.read("file-0000.dat"))
                now = time.perf_counter()
                gaps.append(now - last)
                last = now

        readers = [threading.Thread(target=rollback_reader) for _ in range(4)]
        for thread in readers:
            thread.start()
        time.sleep(0.1)
        started = time.perf_counter()
        restored = manager.rollback()
        rollback_seconds = time.perf_counter() - started
        time.sleep(0.1)
        stop.set()
        for thread in readers:
            thread.join(timeout=5)

        print(f"rollback total: {rollback_seconds:.3f} s")
        print(f"rollback switch: {restored.switch_seconds * 1e3:.3f} ms")
        print(
            "max read gap during rollback: "
            f"{max(gaps) * 1e3:.1f} ms ({len(gaps)} reads)"
        )
        print(
            "rollback target:",
            restored.version,
            "previous current was",
            second.version,
        )
        manager.close()


if __name__ == "__main__":
    main()
