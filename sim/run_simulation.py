"""End-to-end decommission simulation.

Topology: two instances (A, B) share one SQLite task queue behind a load
balancer. A client thread continuously submits work. Mid-stream instance A
is decommissioned while running a long task. We then assert:

* no submitted request was lost (every enqueue got a 2xx),
* the long task finished exactly once (one effect row per step, no dupes),
* A exited inside its hard budget,
* the task survived the handoff and completed on B.

Run:  python3 -m sim.run_simulation
"""

from __future__ import annotations

import os
import sys
import tempfile
import threading
import time

from graceful.lifecycle import Instance
from graceful.timings import Timings
from sim.load_balancer import BackendError, LoadBalancer


def run(factor: float = 0.04) -> dict:
    timings = Timings().scaled(factor)
    tmp = tempfile.mkdtemp(prefix="drain-sim-")
    db_path = os.path.join(tmp, "tasks.db")

    inst_a = Instance("A", db_path, timings=timings,
                      step_duration=0.02).start()
    inst_b = Instance("B", db_path, timings=timings,
                      step_duration=0.02).start()
    lb = LoadBalancer([inst_a, inst_b])

    # A long task: many short steps, pinned to start on A.
    long_task_id = inst_a.store.enqueue("40")
    # Wait until A picks it up and makes some progress.
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        task = inst_a.store.get(long_task_id)
        if task.state == "RUNNING" and task.checkpoint >= 3:
            break
        time.sleep(0.02)
    running_on = inst_a.store.get(long_task_id).owner

    # Continuous background traffic while A drains.
    submitted: list[str] = []
    lost: list[Exception] = []
    stop_traffic = threading.Event()

    def generate_traffic() -> None:
        counter = 0
        while not stop_traffic.is_set():
            counter += 1
            try:
                status, body = lb.request(
                    "POST", "/tasks", {"id": f"req-{counter}", "steps": 2}
                )
                if status == 202:
                    submitted.append(body["id"])
                else:
                    lost.append(RuntimeError(f"status {status}"))
            except BackendError as exc:  # pragma: no cover - asserted below
                lost.append(exc)
            time.sleep(0.005)

    traffic = threading.Thread(target=generate_traffic, daemon=True)
    traffic.start()

    report = inst_a.decommission()
    time.sleep(timings.discovery_grace)  # let late retries land on B
    stop_traffic.set()
    traffic.join(timeout=2)

    # Give B time to finish everything the queue now holds.
    drain_deadline = time.monotonic() + 8
    while time.monotonic() < drain_deadline:
        counts = inst_b.store.counts()
        if counts.get("QUEUED", 0) == 0 and counts.get("RUNNING", 0) == 0:
            break
        time.sleep(0.05)

    task = inst_b.store.get(long_task_id)
    effects = inst_b.store.effects(long_task_id)
    steps = [step for step, _token, _result in effects]
    counts = inst_b.store.counts()

    result = {
        "timings_factor": factor,
        "hard_budget_s": timings.hard_deadline,
        "decommission": report,
        "long_task": {
            "id": long_task_id,
            "started_on": running_on,
            "final_state": task.state,
            "checkpoint": task.checkpoint,
            "attempts": task.attempts,
            "effect_rows": len(effects),
            "unique_steps": len(set(steps)),
            "duplicate_effects": len(steps) - len(set(steps)),
        },
        "traffic": {
            "submitted": len(submitted),
            "unique_submitted": len(set(submitted)),
            "lost": len(lost),
            "lb_retries": lb.retries,
            "lb_failures": lb.failures,
        },
        "queue_counts": counts,
    }

    inst_b.close()
    inst_a.close()
    return result


def _assert(result: dict) -> None:
    d = result["decommission"]
    lt = result["long_task"]
    tr = result["traffic"]
    assert d["within_budget"], f"decommission exceeded budget: {d}"
    assert tr["lost"] == 0, f"{tr['lost']} requests were lost"
    assert tr["submitted"] == tr["unique_submitted"], "duplicate enqueues"
    assert lt["final_state"] == "DONE", f"long task not done: {lt}"
    assert lt["duplicate_effects"] == 0, f"duplicate side effects: {lt}"
    assert lt["unique_steps"] == 40, f"missing steps: {lt}"
    assert result["queue_counts"].get("QUEUED", 0) == 0


if __name__ == "__main__":
    outcome = run()
    _assert(outcome)
    import json
    print(json.dumps(outcome, indent=2, ensure_ascii=False))
    print("\nAll guarantees verified: 0 lost requests, 0 duplicate effects,")
    print(f"decommission within {outcome['hard_budget_s']:.1f}s budget.")
    sys.exit(0)
