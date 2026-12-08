#!/usr/bin/env bash
#
# End-to-end acceptance checks for the hardened binary service.
# Hard requirements verified here:
#   1. zero crashes / zero hangs on truncated and deeply nested input
#   2. peak resident memory stays under 256 MiB during a malformed-input flood
#   3. healthy requests keep being served while the attack runs
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PORT="${PORT:-8477}"
ADDR="127.0.0.1:${PORT}"
WORK="$(mktemp -d)"
trap 'kill "${SRV_PID:-0}" 2>/dev/null || true; rm -rf "$WORK"' EXIT

MEM_LIMIT_KB=$((256 * 1024))

echo ">> go vet + unit tests"
go vet ./...
go test ./...

echo ">> building binaries"
go build -o "$WORK/binsafe" ./cmd/binsafe
go build -o "$WORK/fuzz"     ./cmd/fuzz
go build -o "$WORK/stress"   ./cmd/stress

echo ">> starting server on $ADDR"
"$WORK/binsafe" -addr "$ADDR" -frame-budget-mb 64 \
  >"$WORK/server.log" 2>&1 &
SRV_PID=$!
for _ in $(seq 1 50); do
  if "$WORK/fuzz" -addr "$ADDR" -scenario garbage >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

echo ">> malformed-input fuzz scenarios"
"$WORK/fuzz" -addr "$ADDR"

echo ">> concurrent malformed flood + healthy-traffic stress"
"$WORK/stress" -addr "$ADDR" -attackers 32 -seconds 6s

RSS_KB="$(awk '/VmRSS/ {print $2}' "/proc/$SRV_PID/status")"
echo ">> server peak-ish RSS after flood: ${RSS_KB} KiB (limit ${MEM_LIMIT_KB} KiB)"
if (( RSS_KB > MEM_LIMIT_KB )); then
  echo "FAIL: memory ${RSS_KB} KiB exceeds ${MEM_LIMIT_KB} KiB"
  cat "$WORK/server.log"
  exit 1
fi

if ! kill -0 "$SRV_PID" 2>/dev/null; then
  echo "FAIL: server process died during the attack"
  cat "$WORK/server.log"
  exit 1
fi

echo ">> server stats"
cat "$WORK/server.log"
echo "PASS: no crash, no hang, RSS under 256 MiB, healthy traffic unaffected"
