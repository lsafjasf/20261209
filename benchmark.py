"""Million-node local dependency index benchmark.

The wide DAG exercises successful, complete ancestor queries at scale.
The optional deep chain is the adversarial case: the query must fail closed
before the tail-latency budget instead of returning a partial answer.
"""

from __future__ import annotations

import argparse
import gc
import json
import random
import statistics
import time

from depindex import DependencyIndex, EntitySpec, QueryTimeout


def build_wide_specs(nodes: int, roots: int = 256, span: int = 1000) -> list[EntitySpec]:
    specs: list[EntitySpec] = []
    for index in range(roots):
        specs.append(EntitySpec(f"r{index}", f"r{index}@1", (), generation=1))
    for index in range(roots, nodes):
        group = index // span
        root = f"r{group % roots}@1"
        previous = index - span
        if previous >= roots:
            parents = (root, f"v{previous}@1")
        else:
            parents = (root,)
        specs.append(
            EntitySpec(f"k{index}", f"v{index}@1", parents, generation=1)
        )
    return specs


def build_chain_specs(nodes: int) -> list[EntitySpec]:
    specs: list[EntitySpec] = []
    for index in range(nodes):
        parents = (f"c{index - 1}@1",) if index else ()
        specs.append(EntitySpec(f"q{index}", f"c{index}@1", parents, generation=1))
    return specs


def expected_wide_ancestors(node: int, roots: int = 256, span: int = 1000) -> set[str]:
    result: set[str] = set()
    current = node
    while current >= roots:
        group = current // span
        result.add(f"r{group % roots}@1")
        previous = current - span
        if previous >= roots:
            result.add(f"v{previous}@1")
        current = previous
    return result


def check_sample(
    index: DependencyIndex, nodes: int, samples: int = 200
) -> dict[str, int]:
    rng = random.Random(20261210)
    missing = merged = failures = 0
    for _ in range(samples):
        node = rng.randrange(256, nodes)
        expected = expected_wide_ancestors(node)
        try:
            actual = set(index.ancestors(f"k{node}"))
        except QueryTimeout:
            failures += 1
            continue
        missing += len(expected - actual)
        if actual - expected:
            merged += 1
    return {
        "missing_ancestors": missing,
        "merged_entities": merged,
        "query_failures": failures,
    }


def measure_queries(
    index: DependencyIndex, keys: list[str], queries: int
) -> dict[str, float | int]:
    rng = random.Random(20261209)
    samples: list[float] = []
    successes = failures = 0
    for _ in range(50):
        index.ancestors(rng.choice(keys))
    for _ in range(queries):
        key = rng.choice(keys)
        started = time.perf_counter_ns()
        try:
            index.ancestors(key)
        except QueryTimeout:
            failures += 1
        else:
            successes += 1
        samples.append((time.perf_counter_ns() - started) / 1_000_000)
    ordered = sorted(samples)
    return {
        "queries": queries,
        "successes": successes,
        "fail_closed": failures,
        "p50_ms": round(statistics.median(ordered), 3),
        "p99_ms": round(ordered[max(0, int(len(ordered) * 0.99) - 1)], 3),
        "max_ms": round(ordered[-1], 3),
    }


def run_deep_check(nodes: int, budget_ms: float) -> dict[str, float | int | str]:
    specs = build_chain_specs(nodes)
    index = DependencyIndex(query_budget_ms=max(1.0, budget_ms - 80.0))
    started = time.perf_counter()
    index.bulk_load(specs)
    build_s = time.perf_counter() - started
    del specs
    gc.collect()
    started = time.perf_counter_ns()
    outcome = "complete"
    try:
        index.ancestors(f"q{nodes - 1}")
    except QueryTimeout:
        outcome = "fail_closed"
    elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
    index.close()
    return {
        "nodes": nodes,
        "build_s": round(build_s, 3),
        "outcome": outcome,
        "elapsed_ms": round(elapsed_ms, 3),
        "within_budget": int(elapsed_ms <= budget_ms),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, default=1_000_000)
    parser.add_argument("--queries", type=int, default=500)
    parser.add_argument("--budget-ms", type=float, default=300.0)
    parser.add_argument("--deep-check", action="store_true")
    args = parser.parse_args()

    started = time.perf_counter()
    specs = build_wide_specs(args.nodes)
    index = DependencyIndex(query_budget_ms=max(1.0, args.budget_ms - 80.0))
    index.bulk_load(specs)
    build_s = time.perf_counter() - started
    del specs
    gc.collect()
    keys = [f"k{i}" for i in range(256, args.nodes)]
    metrics = measure_queries(index, keys, args.queries)
    integrity = check_sample(index, args.nodes)
    metrics["nodes"] = args.nodes
    metrics["build_s"] = round(build_s, 3)
    metrics["budget_ms"] = args.budget_ms
    metrics.update(integrity)
    ok = (
        metrics["max_ms"] <= args.budget_ms
        and integrity["missing_ancestors"] == 0
        and integrity["merged_entities"] == 0
        and integrity["query_failures"] == 0
    )
    index.close()

    deep = None
    if args.deep_check:
        del index
        gc.collect()
        deep = run_deep_check(args.nodes, args.budget_ms)
        ok = ok and bool(deep["within_budget"])

    print(json.dumps({"ok": ok, "wide": metrics, "deep": deep}, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
