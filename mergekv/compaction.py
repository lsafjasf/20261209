"""Compaction candidate selection."""

from __future__ import annotations

from dataclasses import dataclass

from .segment import Segment


@dataclass(slots=True)
class CompactionTask:
    segments: list[Segment]
    estimated_bytes: int
    drop_tombstones: bool
    needs_exact_estimate: bool = False

    @property
    def ids(self) -> tuple[int, ...]:
        return tuple(seg.segment_id for seg in self.segments)

    @property
    def total_input_bytes(self) -> int:
        return sum(seg.size for seg in self.segments)


class CompactionPlanner:
    """Pick a contiguous, non-overlapping fan-in under a byte ceiling.

    Segments are ordered newest to oldest.  Compaction replaces a contiguous
    slice in place, preserving the sequence-range ordering that lets point
    reads stop once they see an entry newer than every remaining segment.
    """

    def __init__(
        self,
        *,
        max_fan_in: int = 8,
        target_segment_bytes: int = 32 * 1024 * 1024,
        force_merge_segments: int = 24,
    ):
        self.max_fan_in = max(2, int(max_fan_in))
        self.target_segment_bytes = max(4096, int(target_segment_bytes))
        self.force_merge_segments = max(
            self.max_fan_in, int(force_merge_segments)
        )

    @staticmethod
    def estimate_output_bytes(total_input_bytes: int) -> int:
        # Sorted merge never expands values; this covers index/footer growth.
        return total_input_bytes + total_input_bytes // 16 + 8 * 1024

    def pick(
        self,
        active: list[Segment],
        busy: set[int],
        temp_limit: int,
        excluded: set[tuple[int, ...]] | None = None,
    ) -> CompactionTask | None:
        excluded = excluded or set()
        n = len(active)
        if n < 2:
            return None
        usable_estimate = max(1, int(temp_limit))
        best = None
        best_score = None
        longest = None
        longest_score = None
        pair = None
        pair_score = None
        fallback = None
        fallback_score = None

        for start in range(n):
            if active[start].segment_id in busy:
                continue
            total = 0
            max_member = 0
            for length in range(1, min(self.max_fan_in, n - start) + 1):
                seg = active[start + length - 1]
                if seg.segment_id in busy:
                    break
                total += seg.size
                max_member = max(max_member, seg.size)
                if length < 2:
                    continue
                ids = tuple(
                    item.segment_id
                    for item in active[start : start + length]
                )
                if ids in excluded:
                    continue
                estimate = self.estimate_output_bytes(total)
                group = active[start : start + length]
                score = (total, -length, start)
                if estimate > usable_estimate:
                    if max_member <= usable_estimate:
                        # Overlapping runs may deduplicate to a much smaller
                        # output.  Let the worker compute the exact bound.
                        fallback_score_candidate = (-length, total, start)
                        if (
                            fallback_score is None
                            or fallback_score_candidate < fallback_score
                        ):
                            fallback = group
                            fallback_score = fallback_score_candidate
                    continue
                if estimate <= self.target_segment_bytes or length == 2:
                    if best_score is None or score < best_score:
                        best, best_score = (group, estimate), score
                forced_score = (-length, total, start)
                if longest_score is None or forced_score < longest_score:
                    longest, longest_score = (group, estimate), forced_score
                if length == 2:
                    if pair_score is None or score < pair_score:
                        pair, pair_score = (group, estimate), score

        if n <= self.force_merge_segments and best is not None:
            selected, estimate = best
            needs_exact = False
        elif longest is not None:
            selected, estimate = longest
            needs_exact = False
        elif pair is not None:
            selected, estimate = pair
            needs_exact = False
        elif fallback is not None:
            selected, estimate = fallback, 0
            needs_exact = True
        else:
            return None
        return CompactionTask(
            segments=selected,
            estimated_bytes=estimate,
            drop_tombstones=selected[-1].segment_id == active[-1].segment_id,
            needs_exact_estimate=needs_exact,
        )

