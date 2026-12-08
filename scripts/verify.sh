#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m unittest discover -s tests -v
python3 bench.py --segments 16 --keys 2000 --readers 4 --workers 4

