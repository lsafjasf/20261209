#!/usr/bin/env bash
# Full verification for the partition log restart recovery delivery.
# Runs the 21-test suite, the benchmark/contract checks and the demo,
# then writes artifacts/verification-summary.json.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p artifacts
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"

echo "== [1/4] unittest discover -s tests -v =="
python3 -m unittest discover -s tests -v 2>&1 | tee artifacts/test-output.txt

echo
echo "== [2/4] benchmarks and hard contracts =="
python3 scripts/benchmark.py

echo
echo "== [3/4] end-to-end demo =="
set +e
python3 demo.py > artifacts/demo-output.txt 2>&1
demo_code=$?
set -e
echo "$demo_code" > artifacts/demo-exit.txt
tail -n 25 artifacts/demo-output.txt
if [ "$demo_code" -ne 0 ]; then
  echo "demo.py failed with exit code $demo_code" >&2
  exit "$demo_code"
fi

echo
echo "== [4/4] verification summary =="
python3 scripts/summarize.py

echo
echo "VERIFY OK: 21 tests, duplicate=0 gap=0 uncommitted-visible=0, recovery < 5s"
