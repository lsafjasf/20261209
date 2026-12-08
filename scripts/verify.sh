#!/usr/bin/env bash
set -euo pipefail

python3 -m compileall -q dirpatrol tests benchmarks
python3 -m unittest discover -s tests -v
python3 benchmarks/scan_benchmark.py --json

