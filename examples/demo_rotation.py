"""End-to-end demonstration of a throttled tenant key rotation.

Run with::

    python3 examples/demo_rotation.py

Everything uses the deterministic simulated clock, so the demo finishes in
milliseconds while still exercising the same throttle/feedback code path as
production.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from keyrotation.budget import BYTES_PER_GB, RotationBudget
from keyrotation.keyring import KeyDirectory, KeyState
from keyrotation.rotation import RotationManager
from keyrotation.storage import ObjectStore
from keyrotation.throttle import LinkSimulator, SimClock


def main() -> None:
    clock = SimClock()
    directory = KeyDirectory()
    directory.provision("acme")
    store = ObjectStore()
    manager = RotationManager(directory, store, clock=clock)

    object_count = 100
    # Small objects keep each migration step under one rate-interval of
    # traffic so the utilization/contention model stays inside its range.
    object_size = 8 * 1024
    for index in range(object_count):
        manager.write("acme", f"obj-{index:04d}", b"x" * object_size)

    link = LinkSimulator(link_rate_bytes_per_sec=125e6)
    budget = RotationBudget(
        dataset_bytes=object_count * object_size,
        deadline_seconds=1800,
        link_rate_bytes_per_sec=link.link_rate_bytes_per_sec,
    )
    job = manager.start_rotation(
        "acme",
        max_rate_bytes_per_sec=budget.migration_cap,
        budget=budget,
    )

    # New writes landing mid-rotation immediately use the new key.
    manager.write("acme", "obj-during-rotation", b"new")
    assert store.get("acme", "obj-during-rotation").kek_version == job.new_version

    # Online traffic inside its 20% reservation; the closed-loop test in the
    # test suite covers the over-budget contention case separately.
    foreground_load = 0.15 * link.link_rate_bytes_per_sec

    def latency_probe(_job) -> float:
        offered = foreground_load + _job.throttler.current_rate
        return link.foreground_latency(offered)

    manager.migrate_all(job, foreground_latency_probe=latency_probe)
    manager.finalize(job)

    ring = directory.ring("acme")
    moved = object_count * object_size
    print("rotation finished")
    print(f"  old key state        : {ring.state_of(job.old_version).value}")
    print(f"  old key zeroized     : {ring.material_is_zeroized(job.old_version)}")
    print(f"  residual objects     : {len(manager.residuals(job))}")
    print(f"  bytes migrated       : {moved / BYTES_PER_GB:.3f} GB")
    print(f"  final throttle rate  : {job.throttler.current_rate / 1e6:.2f} MB/s")
    print(f"  observed p99 ratio   : {job.monitor.p99_ratio():.3f}x baseline")
    print(f"  simulated duration   : {clock.now():.3f}s")
    print(f"  throttle wait total  : {job.throttle_waits:.3f}s")
    assert ring.state_of(job.old_version) is KeyState.REVOKED
    assert job.monitor.p99_ratio() <= 1.2


if __name__ == "__main__":
    main()
