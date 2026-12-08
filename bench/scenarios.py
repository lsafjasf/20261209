from __future__ import annotations

from dataclasses import dataclass

from io_scheduler.types import SLOConfig, TenantConfig
from sim.device import DeviceModel
from sim.engine import SimResult, Simulator
from sim.workload import WorkloadSpec


REQUEST_SIZE = 64 * 1024
DURATION = 3.0


@dataclass(slots=True)
class Scenario:
    name: str
    description: str
    simulator: Simulator
    cancel_at: float | None = None
    cancel_tenant: str | None = None
    baseline_bps: float = 0.0

    def run(self) -> SimResult:
        return self.simulator.run(
            DURATION,
            cancel_at=self.cancel_at,
            cancel_tenant=self.cancel_tenant,
        )


def _device() -> DeviceModel:
    return DeviceModel()


def baseline_scenario() -> tuple[Scenario, float]:
    """Single saturated tenant: the unconstrained device baseline."""
    device = _device()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [WorkloadSpec("solo", offered_bps=baseline * 1.5, seed=11)]
    configs = {"solo": TenantConfig("solo", weight=1, min_share=1.0)}
    sim = Simulator(workloads, device=device, tenant_configs=configs)
    return Scenario("baseline", "单租户饱和基线吞吐", sim), baseline


def overload_scenario(slo: SLOConfig) -> Scenario:
    """High-weight tenant floods the device while low-weight stays active."""
    device = _device()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [
        WorkloadSpec("high", offered_bps=baseline * 2.0, seed=21),
        WorkloadSpec("low", offered_bps=baseline * 0.5, seed=22),
    ]
    configs = {
        "high": TenantConfig("high", weight=10, min_share=0.05),
        "low": TenantConfig("low", weight=1, min_share=0.05),
    }
    sim = Simulator(workloads, device=device, slo=slo, tenant_configs=configs)
    return Scenario(
        "overload",
        "高权重洪峰下低权重仍获保底服务",
        sim,
        baseline_bps=baseline,
    )


def fairness_scenario(slo: SLOConfig) -> Scenario:
    """Sustainable contention where the device can serve all offered work.

    Total offered load stays under device capacity, so no load has to be
    shed. This is the regime where the 'high weight may drop at most 10%'
    fairness trade-off is meaningful and measurable.
    """
    device = _device()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [
        WorkloadSpec("high", offered_bps=baseline * 0.82, seed=41),
        WorkloadSpec("low", offered_bps=baseline * 0.08, seed=42),
    ]
    configs = {
        "high": TenantConfig("high", weight=10, min_share=0.05),
        "low": TenantConfig("low", weight=1, min_share=0.05),
    }
    sim = Simulator(workloads, device=device, slo=slo, tenant_configs=configs)
    return Scenario(
        "fairness",
        "可承载竞争下按 10:1 权重分配，高权重让渡 <=10%",
        sim,
        baseline_bps=baseline,
    )


def high_solo_scenario(slo: SLOConfig) -> Scenario:
    """High-weight tenant alone, offered load identical to the fairness run.

    Used as the reference for how much throughput the high-weight tenant
    would obtain without contention; the fairness drop is measured against
    this rather than the saturated device ceiling.
    """
    device = _device()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [
        WorkloadSpec("high", offered_bps=baseline * 0.82, seed=41),
    ]
    configs = {"high": TenantConfig("high", weight=10, min_share=1.0)}
    sim = Simulator(workloads, device=device, slo=slo, tenant_configs=configs)
    return Scenario(
        "high_solo",
        "高权重同负载独占对照",
        sim,
        baseline_bps=baseline,
    )


def cancel_recovery_scenario(slo: SLOConfig) -> Scenario:
    """Low-weight tenant cancels its backlog mid-run, then recovers."""
    device = _device()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [
        WorkloadSpec("high", offered_bps=baseline * 2.0, seed=31),
        WorkloadSpec("low", offered_bps=baseline * 0.5, seed=32),
    ]
    configs = {
        "high": TenantConfig("high", weight=10, min_share=0.05),
        "low": TenantConfig("low", weight=1, min_share=0.05),
    }
    sim = Simulator(workloads, device=device, slo=slo, tenant_configs=configs)
    return Scenario(
        "cancel_recovery",
        "取消立即归还容量，恢复后吞吐回到基线 90% 以上",
        sim,
        cancel_at=DURATION / 2,
        cancel_tenant="low",
        baseline_bps=baseline,
    )
