#!/usr/bin/env python3
"""End-to-end demonstration for safe online capacity adjustment.

Run:
    python3 demo.py
    python3 demo.py --json
"""

from __future__ import annotations

import argparse
import json
import tempfile
import threading
import time
from pathlib import Path

from online_capacity import FileBackend, OnlineCapacityVolume, ShrinkUnsafe


def run_demo(as_json: bool = False) -> int:
    demo_started = time.monotonic()
    writer_count = 8
    writes_per_writer = 32
    payload_size = 64
    expected_records = writer_count * writes_per_writer

    records: list[tuple[int, bytes]] = []
    records_lock = threading.Lock()
    errors: list[BaseException] = []
    resize_timings: dict[str, float] = {}
    unsafe_detail: dict[str, int] = {}

    with tempfile.TemporaryDirectory(prefix="online-capacity-") as temporary:
        volume_path = Path(temporary) / "volume.bin"
        volume = OnlineCapacityVolume(
            FileBackend(volume_path, 64 * 1024),
            write_timeout=5.0,
            io_lock_timeout=5.0,
            resize_timeout=600.0,
        )

        def writer(worker_id: int) -> None:
            try:
                for sequence in range(writes_per_writer):
                    payload = bytes(
                        (worker_id * 31 + sequence * 7 + index) & 0xFF
                        for index in range(payload_size)
                    )
                    offset = volume.write_with_retry(
                        payload, timeout=2.0, total_timeout=20.0
                    )
                    with records_lock:
                        records.append((offset, payload))
            except BaseException as exc:  # noqa: BLE001 - reported by demo
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(worker,)) for worker in range(writer_count)]
        for thread in threads:
            thread.start()

        wait_deadline = time.monotonic() + 5.0
        while volume.status().used < 4096 and time.monotonic() < wait_deadline:
            time.sleep(0.005)

        started = time.monotonic()
        expanded = volume.resize_capacity(256 * 1024)
        resize_timings["expand_256KiB_ms"] = (time.monotonic() - started) * 1000.0

        started = time.monotonic()
        shrunk = volume.resize_capacity(128 * 1024)
        resize_timings["shrink_128KiB_ms"] = (time.monotonic() - started) * 1000.0

        unsafe_target = volume.status().used - 1
        unsafe_rejected = False
        try:
            volume.resize_capacity(unsafe_target)
        except ShrinkUnsafe as exc:
            unsafe_rejected = True
            unsafe_detail = {
                "target": exc.target,
                "safe_floor": exc.safe_floor,
                "used": exc.used,
                "reserved": exc.reserved,
            }

        for thread in threads:
            thread.join(10.0)
            if thread.is_alive():
                errors.append(RuntimeError("writer thread did not finish within 10s"))

        data_mismatches = 0
        for offset, payload in records:
            if volume.read(offset, len(payload)) != payload:
                data_mismatches += 1

        snapshot = volume.status()
        capacity_difference = abs(snapshot.capacity - volume.backend.capacity())
        final_capacity = snapshot.capacity
        volume.sync()
        volume.close()

    elapsed_ms = (time.monotonic() - demo_started) * 1000.0
    max_resize_ms = max(resize_timings.values(), default=0.0)
    ok = (
        not errors
        and len(records) == expected_records
        and data_mismatches == 0
        and capacity_difference == 0
        and snapshot.write_errors == 0
        and snapshot.capacity_mismatches == 0
        and unsafe_rejected
        and max_resize_ms < 600_000.0
    )

    result = {
        "ok": ok,
        "initial_capacity_bytes": 64 * 1024,
        "expanded_capacity_bytes": expanded.capacity,
        "final_capacity_bytes": final_capacity,
        "capacity_difference_bytes": capacity_difference,
        "write_errors": snapshot.write_errors,
        "capacity_mismatches": snapshot.capacity_mismatches,
        "admission_rejections": snapshot.admission_rejections,
        "records_written": len(records),
        "expected_records": expected_records,
        "data_mismatches": data_mismatches,
        "unsafe_shrink_rejected": unsafe_rejected,
        "unsafe_shrink_detail": unsafe_detail,
        "resize_elapsed_ms": {key: round(value, 3) for key, value in resize_timings.items()},
        "max_resize_deadline_seconds": OnlineCapacityVolume.DEFAULT_RESIZE_TIMEOUT,
        "demo_elapsed_ms": round(elapsed_ms, 3),
        "errors": [repr(error) for error in errors],
    }

    if as_json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        print("在线容量调整演示")
        print(f"初始容量: {result['initial_capacity_bytes']} B")
        print(f"扩容后容量: {result['expanded_capacity_bytes']} B")
        print(f"最终容量: {result['final_capacity_bytes']} B")
        print(f"容量差异: {capacity_difference} B")
        print(f"写入错误: {snapshot.write_errors}")
        print(f"容量状态不一致计数: {snapshot.capacity_mismatches}")
        print(f"写入记录校验: {len(records)}/{expected_records}，数据不一致 {data_mismatches}")
        print(f"越过已用空间的缩容: {'已拒绝' if unsafe_rejected else '未拒绝'} {unsafe_detail}")
        print(
            "调整耗时(ms): "
            + ", ".join(f"{key}={value:.3f}" for key, value in resize_timings.items())
            + "；10 分钟上限 600000 ms"
        )
        print(f"演示总耗时: {elapsed_ms:.3f} ms")
        print("结果: PASS" if ok else "结果: FAIL")
        if errors:
            for error in errors:
                print(f"ERROR: {error!r}")
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="print machine-readable JSON")
    args = parser.parse_args()
    return run_demo(as_json=args.json)


if __name__ == "__main__":
    raise SystemExit(main())
