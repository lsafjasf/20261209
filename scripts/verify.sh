#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

python3 -m unittest discover -s tests -v
python3 demo.py
python3 tools/crash_test.py --rounds 3 --acks 25
python3 tools/stress.py \
  --clients 96 \
  --reads 2 \
  --size-mb 8 \
  --read-ms 3 \
  --active 64 \
  --queue 128 \
  --budget-mb 512
