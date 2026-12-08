"""Rotation budget: deadline feasibility under the bandwidth reservation.

The contract allows handing 20% of link bandwidth to background migration
work (i.e. migration is capped at 80% of the link).  Given a dataset size and
a deadline, this module computes the minimum sustained rate needed and
refuses rotations that cannot finish in time.
"""

from __future__ import annotations

from dataclasses import dataclass

from .errors import BudgetInfeasibleError

BYTES_PER_GB = 10**9


@dataclass(frozen=True)
class RotationBudget:
    dataset_bytes: int
    deadline_seconds: float
    link_rate_bytes_per_sec: float
    online_reservation: float = 0.2

    @property
    def migration_cap(self) -> float:
        """Maximum migration rate after reserving bandwidth for online traffic."""
        return self.link_rate_bytes_per_sec * (1.0 - self.online_reservation)

    @property
    def required_rate(self) -> float:
        return self.dataset_bytes / self.deadline_seconds

    @property
    def feasible(self) -> bool:
        return self.required_rate <= self.migration_cap

    def check(self) -> "RotationBudget":
        if not self.feasible:
            raise BudgetInfeasibleError(
                f"need {self.required_rate:,.0f} B/s to move "
                f"{self.dataset_bytes:,.0f} B in {self.deadline_seconds:,.0f}s but "
                f"migration is capped at {self.migration_cap:,.0f} B/s"
            )
        return self

    def projected_duration(self, rate_bytes_per_sec: float) -> float:
        return self.dataset_bytes / rate_bytes_per_sec

    @classmethod
    def for_100gb_30min(
        cls, link_rate_bytes_per_sec: float, online_reservation: float = 0.2
    ) -> "RotationBudget":
        return cls(
            dataset_bytes=100 * BYTES_PER_GB,
            deadline_seconds=30 * 60,
            link_rate_bytes_per_sec=link_rate_bytes_per_sec,
            online_reservation=online_reservation,
        )
