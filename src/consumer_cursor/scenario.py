"""End-to-end scenario driver: build backlog, crash-restart, verify invariants.

Used by both the unittest suite and ``tools/catchup_bench.py``.  The driver
injects crashes at real protocol points and reopens the consumer on the same
on-disk state, mirroring a process restart.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .consumer import Consumer, CrashInjected, record_key

TOPIC = "orders"
PARTITION = 0


@dataclass(frozen=True)
class Fault:
    """One-shot crash trigger.

    ``stage`` is a Consumer fault stage.  ``target_offset`` is a record offset
    for per-record stages (``before_apply``/``after_apply``) or any offset in
    the batch for batch stages (``batch_start``/``after_sink_sync``/
    ``after_cursor_commit``).
    """

    stage: str
    target_offset: int


class FaultPlan:
    def __init__(self, faults: list[Fault] | None = None):
        self._pending = list(faults or [])
        self.fired: list[Fault] = []

    def hook(self, stage: str, ctx: dict[str, Any]) -> None:
        for index, fault in enumerate(self._pending):
            if fault.stage != stage:
                continue
            if stage in ("before_apply", "after_apply"):
                matched = ctx.get("offset") == fault.target_offset
            else:
                matched = ctx.get("batch_start", 0) <= fault.target_offset < ctx.get("batch_end", 0)
            if matched:
                del self._pending[index]
                self.fired.append(fault)
                raise CrashInjected(stage, fault.target_offset)


def generate_backlog(
    log_path: str | os.PathLike[str],
    count: int,
    *,
    seed: int = 20261209,
    write_batch: int = 20000,
) -> int:
    """Write ``count`` ordered records as the initial million-message backlog."""
    from .log import RecordLog

    rng_state = seed
    written = 0
    with RecordLog(log_path) as log:
        while written < count:
            chunk = []
            for offset in range(written, min(written + write_batch, count)):
                # Deterministic pseudo-random payload without importing random
                # overhead in the hot path; keeps generation reproducible.
                rng_state = (rng_state * 1103515245 + 12345) & 0x7FFFFFFF
                amount = 1 + rng_state % 100000
                chunk.append(
                    {
                        "offset": offset,
                        "event_id": f"evt-{offset:010d}",
                        "topic": TOPIC,
                        "partition": PARTITION,
                        "payload": {"seq": offset, "amount": amount, "token": f"tok-{rng_state % 1000003}"},
                    }
                )
            log.append_frames(chunk, sync=True)
            written += len(chunk)
    return written


@dataclass
class RunReport:
    records: int
    batch_size: int
    attempts: int = 0
    crashes: int = 0
    sink_gap_crashes: int = 0
    elapsed_seconds: float = 0.0
    total_records_seen: int = 0
    total_raw_upserts: int = 0
    total_transient_duplicates: int = 0
    cursor_fallbacks: int = 0
    final_cursor_offset: int = -1
    unique_rows: int = 0
    missing_offsets: list[int] = field(default_factory=list)
    extra_keys: list[str] = field(default_factory=list)
    cursor_bytes: int = 0
    sink_bytes: int = 0
    wal_bytes: int = 0
    compactions: int = 0
    fault_stages: list[str] = field(default_factory=list)
    checks: dict[str, bool] = field(default_factory=dict)

    def invariant_ok(self) -> bool:
        return all(self.checks.values()) if self.checks else False


def catch_up_with_restarts(
    log_path: str | os.PathLike[str],
    state_dir: str | os.PathLike[str],
    records: int,
    *,
    batch_size: int = 1000,
    faults: list[Fault] | None = None,
    sink_compact_after_frames: int = 4096,
    time_budget_seconds: float | None = None,
) -> RunReport:
    """Run the consumer, restarting at each injected crash, then verify disk."""
    state_dir = Path(state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)
    plan = FaultPlan(faults)
    report = RunReport(records=records, batch_size=batch_size)
    started = time.perf_counter()
    max_attempts = max(8, len(faults or []) + 4)

    consumer: Consumer | None = None
    for attempt in range(1, max_attempts + 1):
        report.attempts = attempt
        consumer = Consumer(
            log_path,
            state_dir,
            batch_size=batch_size,
            fault=plan.hook,
            sink_compact_after_frames=sink_compact_after_frames,
        )
        try:
            stats = consumer.catch_up()
            _accumulate(report, consumer)
            # Publish a final compacted snapshot so the on-disk WAL is bounded
            # and the verifier reopens from a clean checkpointed sink state.
            consumer.sink.compact()
            report.final_cursor_offset = consumer.committed_offset
            report.unique_rows = consumer.sink.unique_count()
            report.compactions = consumer.sink.stats.compactions
            report.wal_bytes = consumer.sink.wal_bytes()
            report.sink_bytes = consumer.sink.state_bytes()
            consumer.close()
            consumer = None
            break
        except CrashInjected as crash:
            report.crashes += 1
            if crash.stage == "after_sink_sync":
                report.sink_gap_crashes += 1
            if consumer is not None:
                _accumulate(report, consumer)
            report.fault_stages.append(crash.stage)
            # Kernel closes fds on real process death; closing here only mirrors
            # that cleanup.  All durability-critical writes were fsync'd.
            consumer.close()
            consumer = None
            if time_budget_seconds is not None and time.perf_counter() - started > time_budget_seconds:
                raise TimeoutError("catch-up exceeded the time budget") from crash
    else:  # pragma: no cover - defensive
        raise RuntimeError("restart loop did not converge")

    report.elapsed_seconds = time.perf_counter() - started
    report.cursor_bytes = (state_dir / "cursor.json").stat().st_size if (state_dir / "cursor.json").exists() else 0
    _verify_on_disk(report, log_path, state_dir, records)
    return report


def _accumulate(report: RunReport, consumer: Consumer) -> None:
    report.total_records_seen += consumer.stats.records_seen
    report.total_raw_upserts += consumer.sink.stats.raw_upserts
    report.total_transient_duplicates += consumer.sink.stats.duplicate_upserts
    report.cursor_fallbacks += consumer.stats.cursor_fallbacks
    report.fault_stages.extend(consumer.stats.stages_seen)


def _verify_on_disk(report: RunReport, log_path: Path, state_dir: Path, records: int) -> None:
    """Reopen fresh state from disk and independently check every invariant."""
    with Consumer(log_path, state_dir, batch_size=max(1, report.batch_size)) as verifier:
        cursor_offset = verifier.cursor.load().committed_offset
        report.final_cursor_offset = cursor_offset
        table = verifier.sink.rows()
        report.unique_rows = len(table)
        report.compactions = verifier.sink.stats.compactions
        report.wal_bytes = verifier.sink.wal_bytes()
        report.sink_bytes = verifier.sink.state_bytes()
        expected_keys = {record_key({"offset": i}) for i in range(records)}
        actual_keys = set(table)
        missing = sorted(int(key.rsplit("o", 1)[1]) for key in expected_keys - actual_keys)
        extra = sorted(actual_keys - expected_keys)
        report.missing_offsets = missing[:20]
        report.extra_keys = extra[:20]

    report.cursor_bytes = (state_dir / "cursor.json").stat().st_size if (state_dir / "cursor.json").exists() else 0
    # A durable sink/cursor gap exists only for crashes between sink fsync and
    # cursor commit; each such crash replays at most one batch of <= B keys,
    # and idempotent upserts count each re-applied existing key once.
    duplicate_bound = report.sink_gap_crashes * report.batch_size
    report.checks = {
        "cursor_at_end": report.final_cursor_offset == records,
        "zero_skips": not missing and report.final_cursor_offset == records,
        "zero_permanent_duplicates": report.unique_rows == records and not extra,
        "transient_duplicates_bounded": report.total_transient_duplicates <= duplicate_bound,
        "transient_duplicates_within_window": report.total_transient_duplicates <= report.crashes * report.batch_size,
        "cursor_state_o1": report.cursor_bytes <= 4096,
        "wal_bounded_after_compaction": report.wal_bytes < max(1 << 20, report.batch_size * 2048),
    }


def default_crash_plan(records: int, batch_size: int) -> list[Fault]:
    """Spread worst-case ``after_sink_sync`` crashes across the backlog."""
    if records <= batch_size * 4:
        targets = [batch_size]
    else:
        fractions = (0.08, 0.21, 0.37, 0.55, 0.72, 0.88, 0.96)
        targets = [int(records * f) for f in fractions]
    return [Fault("after_sink_sync", min(records - 1, t)) for t in targets]
