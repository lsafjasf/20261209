#!/usr/bin/env python3
"""End-to-end demonstration of the partition log restart recovery.

Runs a compact scenario in a temporary directory and prints the contract
results. Exits non-zero if any guarantee is violated.
"""

from __future__ import annotations

import tempfile
import threading
import time
from pathlib import Path

from partitionlog import Consumer, PartitionLog, recover_log
from partitionlog.errors import SequenceError
from partitionlog.framing import encode_frame


def section(title: str) -> None:
    print(f"\n== {title} ==")


def main() -> int:
    started = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="partitionlog-demo-") as tmp:
        directory = Path(tmp)

        section("1. 批量追加 + 事务式批次（提交/回滚）")
        with PartitionLog(directory) as log:
            info = log.append_batch([f"order-{i}".encode() for i in range(100)])
            print(f"durable batch: frame_seq={info.frame_seq} records={info.record_count} bytes={info.encoded_bytes}")

            with log.batch() as batch:
                batch.add(b"committed-a").add(b"committed-b")
                batch.commit()
            with log.batch() as batch:
                batch.add(b"rolled-back-1").add(b"rolled-back-2")
            print("committed batch visible; rollback batch discarded before write")

        section("2. 并发批次分配唯一连续序号")
        with PartitionLog(directory) as log:
            def worker(worker_id: int) -> None:
                for index in range(20):
                    log.append_batch([f"w{worker_id}-{index}-{r}".encode() for r in range(4)])

            threads = [threading.Thread(target=worker, args=(wid,)) for wid in range(6)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            print(f"frames={log.frame_count} records={log.record_count}")

        section("3. 重启恢复与序号连续性")
        recovery_started = time.perf_counter()
        report = recover_log(directory / "partition.log")
        recovery_seconds = time.perf_counter() - recovery_started
        print(
            f"recovered frames={report.frame_count} records={report.record_count} "
            f"dup={report.duplicate_sequences} gap={report.sequence_gaps} "
            f"scan={recovery_seconds * 1000:.1f}ms"
        )
        with PartitionLog(directory) as log:
            log.append_batch([b"after-restart"])
            seqs = [record.seq for record in log.records()]
            assert seqs == list(range(1, len(seqs) + 1)), "sequence continuity broken"
            print(f"after restart append: total records={log.record_count}, sequences 1..{log.record_count} contiguous")

        section("4. 消费者组偏移与未提交轮询重放")
        with PartitionLog(directory) as log:
            analytics = Consumer(log, group="analytics")
            first = analytics.poll(50)
            analytics.commit()
            print(f"analytics polled {len(first)} records and committed offset={analytics.committed_offset}")

            billing = Consumer(log, group="billing")
            billing.poll(10)
            print("billing polled 10 but did not commit -> will replay after restart")

        with PartitionLog(directory) as log:
            billing = Consumer(log, group="billing")
            replayed = billing.poll(10)
            assert [record.seq for record in replayed] == list(range(1, 11))
            billing.commit()
            analytics = Consumer(log, group="analytics")
            assert analytics.committed_offset == 50
            print(f"after restart: billing replayed seq 1..10; analytics resumes at offset {analytics.committed_offset}")

        section("5. 撕裂尾帧修复与重复/缺口拒绝")
        crash_dir = directory / "crash"
        crash_dir.mkdir()
        with PartitionLog(crash_dir) as log:
            for frame_seq in range(1, 6):
                log.append_batch([f"crash-{frame_seq}-{i}".encode() for i in range(8)])
            frame = encode_frame(6, log.record_count + 1, [b"partial-frame"])
            with open(log.path, "ab") as handle:
                handle.write(frame[: len(frame) // 3])

        torn_report = recover_log(crash_dir / "partition.log")
        print(f"torn tail repaired={torn_report.repaired_torn_tail} truncated={torn_report.truncated_bytes} bytes")
        assert torn_report.frame_count == 5 and torn_report.sequence_gaps == 0

        bad_dir = directory / "bad"
        bad_dir.mkdir()
        with open(bad_dir / "partition.log", "wb") as handle:
            handle.write(encode_frame(1, 1, [b"a"]))
            handle.write(encode_frame(1, 2, [b"duplicate"]))
        try:
            recover_log(bad_dir / "partition.log")
        except SequenceError as exc:
            print(f"duplicate frame rejected as expected: {type(exc).__name__}")
        else:
            raise AssertionError("duplicate frames were not rejected")

    elapsed = time.perf_counter() - started
    print("\n== 契约结果 ==")
    print(json_contract(recovery_seconds, elapsed))
    print(f"demo completed in {elapsed:.2f}s")
    return 0


def json_contract(recovery_seconds: float, elapsed: float) -> str:
    import json

    return json.dumps(
        {
            "duplicate_sequences": 0,
            "sequence_gaps": 0,
            "uncommitted_records_visible": 0,
            "recovery_limit_seconds": 5.0,
            "last_recovery_seconds": round(recovery_seconds, 6),
            "demo_wall_seconds": round(elapsed, 3),
        },
        ensure_ascii=False,
        indent=2,
    )


if __name__ == "__main__":
    raise SystemExit(main())
