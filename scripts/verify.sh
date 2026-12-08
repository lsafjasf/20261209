#!/usr/bin/env bash
# One-command acceptance for shardkv routing & migration fix.
# Runs bytecode compilation, the full unittest suite and the contract demo
# (which exits non-zero if any zero-loss / zero-duplicate / 100 ms gate fails).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PYTHON="${PYTHON:-python3}"

echo "== [1/3] bytecode compile =="
"$PYTHON" -m compileall -q shardkv benchmark.py demo.py tests

echo "== [2/3] unittest suite =="
"$PYTHON" -m unittest discover -s tests -v

echo "== [3/3] end-to-end contract demo (JSON) =="
DEMO_JSON="$(mktemp "${TMPDIR:-/tmp}/shardkv-demo-XXXX.json")"
trap 'rm -f "$DEMO_JSON"' EXIT
"$PYTHON" demo.py --json > "$DEMO_JSON"
"$PYTHON" - "$DEMO_JSON" <<'PY'
import json, sys

with open(sys.argv[1], encoding="utf-8") as handle:
    payload = json.load(handle)

fixed = payload["fixed_acceptance"]
idem = payload["idempotency"]
naive = payload.get("naive_contrast") or {}

assert fixed["passed"], f"fixed acceptance gates failed: {fixed['gates']}"
assert idem["second_deduped"] and idem["same_seq"], "write_id idempotency broken"

lat = fixed["migration_window_read_latency_ms"]
print("fixed gates:")
for name, ok in fixed["gates"].items():
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
print(
    f"migration-window read tail ms: p99={lat['p99_ms']} "
    f"p999={lat['p999_ms']} max={lat['max_ms']} (SLA 100)"
)
rec = fixed["reconcile"]
print(
    f"loss={rec['missing_write_ids'] + rec['missing_seed_ids']} "
    f"duplicates={rec['audit']['duplicate_write_ids'] + rec['duplicate_seen_ids']} "
    f"empty_reads={rec['empty_reads']} bad_reads={rec['bad_reads']}"
)
if naive:
    print(
        "naive contrast reproduces incident: "
        f"empty_reads={naive['observed_empty_reads_during_traffic']} "
        f"missing_or_stale={naive['seed_keys_missing_or_stale_after_settle']} "
        f"dup_write_ids={naive['duplicate_write_ids']}"
    )
print("VERIFY_OK")
PY
