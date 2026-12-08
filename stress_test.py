"""Concurrency stress test for retention cleanup.

Workload:

- racer threads continuously toggle protection on a rotating object set;
- driver threads repeatedly publish new policy revisions, invalidate the
  in-flight jobs and start fresh cleanup jobs;
- a permanent "must survive" set stays protected for the whole run.

Hard requirements:

1. mis-deletions of protected objects must be exactly 0 for the safe engine;
2. after the policy settles, one final cleanup deletes every eligible object
   (100% deletion success) while the permanently protected set fully survives.

``--impl unsafe`` runs a legacy-style cleaner that trusts its scanner
snapshot and deletes without re-validating protection. It must fail, proving
the harness actually detects the protected-object bug.
"""

from __future__ import annotations

import argparse
import random
import threading
import time

from retention import (
    JobState,
    ObjectState,
    ObjectStore,
    PolicyRegistry,
    RetentionEngine,
)


class UnsafeLegacyCleaner:
    """Deliberately broken baseline.

    It takes a snapshot of candidate object ids during the scan and later
    deletes them straight from the snapshot, never re-checking protection or
    policy freshness. An object protected (or the policy changed) after the
    snapshot is taken still gets destroyed: the exact reported bug.
    """

    def __init__(self, store: ObjectStore) -> None:
        self.store = store

    def run(self, bucket: str, now: float, retention_seconds: float) -> int:
        snapshot = [
            record.oid
            for record in self.store.iter_bucket(bucket)
            if record.state is ObjectState.LIVE
            and record.age(now) >= retention_seconds
        ]
        time.sleep(0.01)  # widen the race window for the protection racers
        removed = 0
        for oid in snapshot:
            record = self.store.get(oid)
            if record is None:
                continue
            if record.protected:
                self.store.mis_deletions += 1
            # Bypasses tombstone_if_eligible / purge_if_unprotected.
            self.store.tombstone(oid, now)
            if record.protected:
                # The legacy cleaner has no protected purge gate either.
                with self.store._lock:
                    self.store._objects.pop(oid, None)
                    self.store.purged += 1
                    removed += 1
            else:
                self.store.purge_if_unprotected(oid)
                removed += 1
        return removed


def build_world(count: int, permanent_protected: int) -> tuple[
        ObjectStore, set[str], list[str]]:
    store = ObjectStore()
    now = 1000.0
    permanent = {f"obj-{i}" for i in range(permanent_protected)}
    toggleable: list[str] = []
    for i in range(count):
        oid = f"obj-{i}"
        store.put(oid, "b1", created_at=now - 10_000,
                  protected=(oid in permanent))
        if oid not in permanent:
            toggleable.append(oid)
    return store, permanent, toggleable


def run_safe(count: int, duration: float) -> dict:
    store, permanent, toggleable = build_world(count, permanent_protected=50)
    registry = PolicyRegistry()
    engine = RetentionEngine(store, registry, checkpoint_every=2_000,
                             scan_slice=1_000)
    stop = threading.Event()

    def protection_racer(rng: random.Random) -> None:
        while not stop.is_set():
            oid = rng.choice(toggleable)
            record = store.get(oid)
            if record is not None and record.state is ObjectState.LIVE:
                store.set_protected(oid, rng.random() < 0.5)
            time.sleep(0)

    def policy_driver() -> None:
        revision = 10
        while not stop.is_set():
            revision = max(1, (revision + rng.choice([-1, 1, 5])) % 100)
            policy = registry.publish("b1", retention_seconds=revision)
            engine.invalidate("b1")
            engine.submit(policy)
            time.sleep(0.002)

    rng = random.Random(7)
    threads = [threading.Thread(target=protection_racer, args=(rng,))
               for _ in range(4)]
    threads.append(threading.Thread(target=policy_driver))
    for thread in threads:
        thread.start()
    time.sleep(duration)
    stop.set()
    for thread in threads:
        thread.join(timeout=10)

    # Settle object state too: only the permanent set stays protected.
    for oid in toggleable:
        record = store.get(oid)
        if record is not None and record.state is ObjectState.LIVE:
            store.set_protected(oid, False)

    # Settle the policy, then one authoritative cleanup must converge.
    final_policy = registry.publish("b1", retention_seconds=10)
    for _ in range(3):
        job = engine.run_cleanup(final_policy)
        if job.state is JobState.COMPLETED:
            break

    survivors = {oid for oid in store.all_oids()}
    permanent_alive = sum(1 for oid in permanent if oid in survivors)
    # Every non-protected survivor would mean an eligible object leaked.
    leaked_unprotected = [
        oid for oid in survivors
        if store.get(oid).state is ObjectState.LIVE
        and not store.is_protected(oid)
    ]
    return {
        "mis_deletions": store.mis_deletions,
        "permanent_total": len(permanent),
        "permanent_alive": permanent_alive,
        "leaked_unprotected": len(leaked_unprotected),
        "remaining": len(survivors),
    }


def run_unsafe(count: int) -> dict:
    store, permanent, toggleable = build_world(count, permanent_protected=50)
    cleaner = UnsafeLegacyCleaner(store)
    now = 1000.0
    stop = threading.Event()

    def racer(rng: random.Random) -> None:
        while not stop.is_set():
            oid = rng.choice(toggleable)
            record = store.get(oid)
            if record is not None and record.state is ObjectState.LIVE:
                store.set_protected(oid, True)
            time.sleep(0)

    threads = [threading.Thread(target=racer, args=(random.Random(i),))
               for i in range(4)]
    for thread in threads:
        thread.start()
    for _ in range(5):
        cleaner.run("b1", now, retention_seconds=10)
    stop.set()
    for thread in threads:
        thread.join(timeout=10)

    permanent_alive = sum(1 for oid in permanent
                          if store.get(oid) is not None)
    return {
        "mis_deletions": store.mis_deletions,
        "permanent_total": len(permanent),
        "permanent_alive": permanent_alive,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--impl", choices=("safe", "unsafe"),
                        default="safe")
    parser.add_argument("--count", type=int, default=20_000)
    parser.add_argument("--duration", type=float, default=2.0)
    args = parser.parse_args()

    if args.impl == "unsafe":
        result = run_unsafe(args.count)
        print("unsafe result:", result)
        if result["mis_deletions"] == 0:
            print("FAIL: unsafe baseline produced no mis-deletion "
                  "(harness cannot detect the bug)")
            return 1
        print("OK: harness detected protected-object mis-deletions")
        return 0

    result = run_safe(args.count, args.duration)
    print("safe result:", result)
    ok = (
        result["mis_deletions"] == 0
        and result["permanent_alive"] == result["permanent_total"]
        and result["leaked_unprotected"] == 0
    )
    print("PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
