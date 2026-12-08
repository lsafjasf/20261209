"""End-to-end demonstration of the windowing fixes.

Run:  python3 demo.py

Shows the three defect scenarios and their fixed behavior:
1. a late event corrects only its own window (no wholesale jump),
2. repeated events never double count,
3. old window state is released at the 1.2 x window-size horizon.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "src"))

from windowing import Event, IngestStatus, WindowEngine, WindowStatus  # noqa: E402


def main() -> None:
    engine = WindowEngine(
        window_size=10,
        allowed_lateness=2,
        recompute_delay=1.0,
        start_worker=False,
    )

    print("== on-time events into [0,10) ==")
    for event_id in range(5):
        engine.add(Event(event_id, 1.0, "k"))
    shown = engine.query_window(1.0)
    print(f"displayed count={shown.total_count} version={shown.version}")

    print("\n== duplicate replay ==")
    status = engine.add(Event(0, 1.0, "k"))
    print(f"replay status={status.value}, count still="
          f"{engine.query_window(1.0).total_count}")

    print("\n== advance watermark so [0,10) closes ==")
    engine.add(Event(100, 12.0, "k"))
    engine.sweep()
    print(f"status={engine.query_window(1.0).status.value}")
    shown = engine.query_window(1.0)
    other = engine.query_window(12.0)

    print("\n== late event: buffered, displayed result does not jump ==")
    status = engine.add(Event(200, 5.0, "k"))
    print(f"late status={status.value}")
    print(f"corrected window snapshot stable while deferred? "
          f"{engine.query_window(1.0) is shown}")
    print(f"other window snapshot untouched? "
          f"{engine.query_window(12.0) is other}")
    print(f"count while deferred={engine.query_window(1.0).total_count}")

    print("\n== deferred recompute runs (within 30 s budget) ==")
    engine.flush_pending()
    corrected = engine.query_window(1.0)
    print(f"corrected count={corrected.total_count} version={corrected.version}")

    print("\n== finalization releases heavy state, final value stays ==")
    engine.add(Event(101, 14.0, "k"))
    engine.sweep()
    final = engine.query_window(1.0)
    print(f"status={final.status.value} final_count={final.total_count}")
    print(f"dedup set released? {engine._windows[0].seen == set()}")

    print("\n== eviction at 1.2 x window size; value still in bounded cache ==")
    engine.add(Event(102, 22.0, "k"))
    engine.sweep()
    print(f"window state evicted? {0 not in engine._windows}")
    print(f"cached final count={engine.query_window(1.0).total_count}")

    print(f"\nstats: {engine.stats}")


if __name__ == "__main__":
    main()
