from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class DeviceModel:
    """Simple bandwidth + fixed-overhead storage device.

    Service time for a request is the transfer time at ``bandwidth_bps``
    plus a fixed per-request overhead. With ``slots`` parallel slots the
    aggregate capacity is ``slots * bandwidth_bps`` when every slot is busy.
    """

    bandwidth_bps: float = 32 * 1024 * 1024
    overhead_seconds: float = 50e-6
    slots: int = 8

    def service_time(self, size: int) -> float:
        return size / self.bandwidth_bps + self.overhead_seconds

    def baseline_throughput_bps(self, request_size: int) -> float:
        """Saturated aggregate throughput for a fixed request size."""
        per_request = self.service_time(request_size)
        return self.slots * request_size / per_request
