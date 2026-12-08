from __future__ import annotations

import unittest

from io_scheduler.types import SLOConfig, TenantConfig
from sim.device import DeviceModel
from sim.engine import Simulator
from sim.workload import WorkloadSpec


REQUEST_SIZE = 64 * 1024


def build(
    offered_multipliers: tuple[float, float],
    slo: SLOConfig | None = None,
    seeds: tuple[int, int] = (21, 22),
) -> Simulator:
    device = DeviceModel()
    baseline = device.baseline_throughput_bps(REQUEST_SIZE)
    workloads = [
        WorkloadSpec("high", offered_bps=baseline * offered_multipliers[0], seed=seeds[0]),
        WorkloadSpec("low", offered_bps=baseline * offered_multipliers[1], seed=seeds[1]),
    ]
    configs = {
        "high": TenantConfig("high", weight=10, min_share=0.05),
        "low": TenantConfig("low", weight=1, min_share=0.05),
    }
    return Simulator(workloads, device=device, slo=slo or SLOConfig(),
                     tenant_configs=configs)


class SimulationSLOTest(unittest.TestCase):
    def test_overload_keeps_total_throughput_above_90_percent(self) -> None:
        device = DeviceModel()
        baseline = device.baseline_throughput_bps(REQUEST_SIZE)
        result = build((2.0, 0.5)).run(3.0)
        self.assertGreaterEqual(result.throughput_bps() / baseline, 0.90)

    def test_queue_memory_never_exceeds_budget(self) -> None:
        slo = SLOConfig()
        result = build((2.0, 0.5), slo=slo).run(3.0)
        self.assertLessEqual(
            result.peak_queue_memory_bytes, slo.max_queue_memory_bytes
        )

    def test_tail_latency_within_contract_for_every_tenant(self) -> None:
        slo = SLOConfig()
        result = build((2.0, 0.5), slo=slo).run(3.0)
        for tenant_id, p99 in result.tail_latency(99.0).items():
            with self.subTest(tenant=tenant_id):
                self.assertLessEqual(
                    p99, slo.tail_latency_contract_seconds
                )
        for tenant_id, worst in result.max_waiting().items():
            with self.subTest(tenant=tenant_id, worst=True):
                self.assertLessEqual(
                    worst, slo.tail_latency_contract_seconds
                )

    def test_low_weight_tenant_receives_minimum_service(self) -> None:
        result = build((2.0, 0.5)).run(3.0)
        low_share = (
            result.tenants["low"].served_bytes / result.total_served_bytes
        )
        self.assertGreaterEqual(low_share, 0.05)

    def test_sustainable_load_shares_by_weight(self) -> None:
        result = build((0.82, 0.08)).run(3.0)
        high_share = (
            result.tenants["high"].served_bytes / result.total_served_bytes
        )
        # 10:1 weights -> ~91% high; allow scheduler jitter but stay clearly
        # above the starvation regime and below full monopoly.
        self.assertGreaterEqual(high_share, 0.85)
        self.assertLessEqual(high_share, 0.97)

    def test_cancel_returns_capacity_and_recovery_restores_throughput(self) -> None:
        device = DeviceModel()
        baseline = device.baseline_throughput_bps(REQUEST_SIZE)
        simulator = build((2.0, 0.5), seeds=(31, 32))
        result = simulator.run(3.0, cancel_at=1.5, cancel_tenant="low")
        self.assertGreater(
            result.tenants["low"].canceled, 0,
            "cancellation must actually remove queued/in-flight work",
        )
        recovered = result.window_throughput_bps(1.5, 3.0)
        self.assertGreaterEqual(recovered / baseline, 0.90)

    def test_cancel_frees_memory_budget(self) -> None:
        simulator = build((2.0, 0.5), seeds=(31, 32))
        result = simulator.run(2.0, cancel_at=1.0, cancel_tenant="low")
        self.assertLessEqual(
            result.peak_queue_memory_bytes,
            SLOConfig().max_queue_memory_bytes,
        )


if __name__ == "__main__":
    unittest.main()
