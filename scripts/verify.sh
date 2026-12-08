#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
python3 -m py_compile depindex/*.py benchmark.py
python3 -m unittest discover -s tests
python3 benchmark.py --nodes 1000000 --queries 500 --deep-check
