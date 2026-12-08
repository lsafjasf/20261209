from __future__ import annotations

from io_scheduler.types import SLOConfig

from .evaluate import Evaluation, evaluate
from .scenarios import (
    DURATION,
    baseline_scenario,
    cancel_recovery_scenario,
    fairness_scenario,
    high_solo_scenario,
    overload_scenario,
)


def _print_evaluation(ev: Evaluation) -> None:
    status = "PASS" if ev.passed else "FAIL"
    print(f"\n[{status}] {ev.scenario}")
    for check in ev.checks:
        mark = "✓" if check.passed else "✗"
        print(f"  {mark} {check.name}: {check.detail}")


def main() -> int:
    slo = SLOConfig()
    evaluations: list[Evaluation] = []

    baseline, baseline_bps = baseline_scenario()
    baseline_result = baseline.run()
    measured_baseline = baseline_result.throughput_bps()
    print(
        f"基线吞吐: {measured_baseline/1e6:.1f} MB/s "
        f"(设备理论 {baseline_bps/1e6:.1f} MB/s)"
    )

    overload = overload_scenario(slo)
    overload_result = overload.run()
    evaluations.append(
        evaluate("过载公平性", overload_result, slo, measured_baseline)
    )

    high_solo = high_solo_scenario(slo)
    high_solo_result = high_solo.run()
    high_solo_bps = (
        high_solo_result.tenants["high"].served_bytes / DURATION
    )

    fairness = fairness_scenario(slo)
    fairness_result = fairness.run()
    fairness_offered = sum(
        stream.spec.offered_bps for stream in fairness.simulator.streams
    )
    fairness_ev = evaluate(
        "加权公平(可承载负载)",
        fairness_result,
        slo,
        measured_baseline,
        high_solo_bps=high_solo_bps,
        saturated=False,
        offered_bps=fairness_offered,
    )
    evaluations.append(fairness_ev)

    recovery = cancel_recovery_scenario(slo)
    recovery_result = recovery.run()
    ev = evaluate("取消与恢复", recovery_result, slo, measured_baseline)
    # Recovery-specific check: throughput in the window after the mid-run
    # cancellation must still clear 90% of the device baseline.
    post_start = recovery.cancel_at
    post_throughput = recovery_result.window_throughput_bps(
        post_start, DURATION
    )
    canceled = sum(t.canceled for t in recovery_result.tenants.values())
    ev.add(
        "恢复窗口吞吐 >= 基线 90%",
        post_throughput / measured_baseline >= 0.90,
        f"恢复窗口 {post_throughput/1e6:.1f} MB/s = "
        f"{post_throughput/measured_baseline*100:.1f}% 基线",
    )
    ev.add(
        "取消立即归还容量(取消请求数 > 0 且队列内存回落)",
        canceled > 0
        and recovery_result.peak_queue_memory_bytes
        <= slo.max_queue_memory_bytes,
        f"取消 {canceled} 个请求，全程吞吐 "
        f"{recovery_result.throughput_bps()/measured_baseline*100:.1f}% 基线",
    )
    evaluations.append(ev)

    for ev in evaluations:
        _print_evaluation(ev)

    all_passed = all(ev.passed for ev in evaluations)
    print("\n总体结果:", "全部 SLO 通过" if all_passed else "存在未达标 SLO")
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
