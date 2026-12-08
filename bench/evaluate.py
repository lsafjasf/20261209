from __future__ import annotations

from dataclasses import dataclass, field

from io_scheduler.types import SLOConfig
from sim.engine import SimResult


@dataclass(slots=True)
class Check:
    name: str
    passed: bool
    detail: str


@dataclass(slots=True)
class Evaluation:
    scenario: str
    checks: list[Check] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks)

    def add(self, name: str, passed: bool, detail: str) -> None:
        self.checks.append(Check(name, passed, detail))


def evaluate(
    scenario_name: str,
    result: SimResult,
    slo: SLOConfig,
    baseline_bps: float,
    min_low_share: float = 0.05,
    high_solo_bps: float | None = None,
    saturated: bool = True,
    offered_bps: float = 0.0,
) -> Evaluation:
    """Assert every contractual SLO against a simulation result."""
    ev = Evaluation(scenario_name)

    throughput = result.throughput_bps()
    ratio = throughput / baseline_bps if baseline_bps else 1.0
    if saturated:
        ev.add(
            "总吞吐 >= 基线 90%",
            ratio >= 0.90,
            f"吞吐 {throughput/1e6:.1f} MB/s = 基线 {ratio*100:.1f}%",
        )
    else:
        # Under sustainable (sub-capacity) offered load the device cannot
        # exceed the offered rate; require the scheduler to waste no offered
        # work instead of comparing against the saturated ceiling.
        efficiency = throughput / offered_bps if offered_bps else 1.0
        ev.add(
            "可承载负载下无空载损失(吞吐 >= 供给 95%)",
            efficiency >= 0.95,
            f"吞吐 {throughput/1e6:.1f} MB/s = 供给 {efficiency*100:.1f}%",
        )

    ev.add(
        "等待队列内存 <= 256 MB",
        result.peak_queue_memory_bytes <= slo.max_queue_memory_bytes,
        f"峰值 {result.peak_queue_memory_bytes/(1024**2):.1f} MiB / "
        f"限额 {slo.max_queue_memory_bytes/(1024**2):.0f} MiB",
    )

    tails = result.tail_latency(99.0)
    for tenant_id, p99 in tails.items():
        ev.add(
            f"{tenant_id} 尾延迟(p99) <= 200 ms",
            p99 <= slo.tail_latency_contract_seconds,
            f"p99 {p99*1000:.1f} ms",
        )
    maxes = result.max_waiting()
    for tenant_id, worst in maxes.items():
        ev.add(
            f"{tenant_id} 最大等待 <= 200 ms",
            worst <= slo.tail_latency_contract_seconds,
            f"max {worst*1000:.1f} ms",
        )

    if "low" in result.tenants and result.total_served_bytes:
        low_share = result.tenants["low"].served_bytes / result.total_served_bytes
        ev.add(
            "低权重租户获得最低服务(>=5% 份额)",
            low_share >= min_low_share,
            f"低权重份额 {low_share*100:.1f}%",
        )
        if "high" in result.tenants and high_solo_bps:
            high_throughput = result.tenants["high"].served_bytes / result.duration
            high_ratio = high_throughput / high_solo_bps
            high_share = (
                result.tenants["high"].served_bytes / result.total_served_bytes
            )
            ev.add(
                "高权重吞吐下降 <= 10%(相对独占基线)",
                high_ratio >= 0.90,
                f"高权重 {high_throughput/1e6:.1f} MB/s = 独占基线 "
                f"{high_ratio*100:.1f}%，份额 {high_share*100:.1f}%",
            )
    return ev
