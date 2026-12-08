#!/usr/bin/env bash
#
# End-to-end acceptance checks for deterministic replay.
# Validates the four hard requirements:
#   1. cross-environment determinism (identical hashes/summaries)
#   2. source-order stability under parallel replay
#   3. every anomaly is locatable back to its exact source line
#   4. parallel throughput >= 85% of the sequential baseline and
#      peak resident memory stays under the 512 MiB budget
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

LINES="${LINES:-1000000}"
ACTORS="${ACTORS:-256}"
MEM_LIMIT_KB=$((512 * 1024))
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

echo ">> building binaries"
go build -o "$WORK/replay"  ./cmd/replay
go build -o "$WORK/genlog"  ./cmd/genlog
go build -o "$WORK/locate"  ./cmd/locate

echo ">> generating $LINES-line log with injected anomalies"
"$WORK/genlog" -out "$WORK/log.jsonl" -lines "$LINES" -actors "$ACTORS" \
  -anomaly-pct 2 -manifest "$WORK/injected.jsonl"

echo ">> sequential baseline"
/usr/bin/time -f "%e %M" -o "$WORK/seq.time" \
  "$WORK/replay" -input "$WORK/log.jsonl" \
  -results "$WORK/seq.r" -anomalies "$WORK/seq.a" -summary "$WORK/seq.s" \
  -mode sequential >/dev/null
read -r SEQ_SEC SEQ_RSS < "$WORK/seq.time"

echo ">> parallel replay (isolated, host/time-neutral environment)"
env -i PATH="$PATH" TZ=America/New_York HOSTNAME=host-x USER=u HOME=/tmp/none GOMAXPROCS=1 \
  /usr/bin/time -f "%e %M" -o "$WORK/par.time" \
  "$WORK/replay" -input "$WORK/log.jsonl" \
  -results "$WORK/par.r" -anomalies "$WORK/par.a" -summary "$WORK/par.s" \
  -mode parallel -shards 7 -max-in-flight 2048 >/dev/null
read -r PAR_SEC PAR_RSS < "$WORK/par.time"

echo ">> [1] determinism: outputs and summaries must be byte-identical"
diff -q "$WORK/seq.r" "$WORK/par.r"
diff -q "$WORK/seq.a" "$WORK/par.a"
diff -q "$WORK/seq.s" "$WORK/par.s"
echo "   result  sha256 $(sha256sum "$WORK/par.r" | cut -d' ' -f1)"
echo "   anomaly sha256 $(sha256sum "$WORK/par.a" | cut -d' ' -f1)"

echo ">> [2] order stability: result line_no must be strictly increasing"
python3 - "$WORK/par.r" <<'PY'
import json, sys
prev = 0
for n, line in enumerate(open(sys.argv[1]), 1):
    line_no = json.loads(line)["line_no"]
    if line_no <= prev:
        sys.exit(f"order drift at output row {n}: {line_no} after {prev}")
    prev = line_no
print(f"   {prev} results emitted in strict source order")
PY

echo ">> [3] locatability: every anomaly resolves to its source line"
LOC_OUT=$("$WORK/locate" -input "$WORK/log.jsonl" -ledger "$WORK/par.a")
echo "$LOC_OUT" | sed 's/^/   /'
echo "$LOC_OUT" | grep -q '"all_located": true'
python3 - "$WORK/injected.jsonl" "$WORK/par.a" <<'PY'
import json, sys
inj = {json.loads(l)["line_no"]: json.loads(l)["kind"]
       for l in open(sys.argv[1]) if l.strip()}
led = {json.loads(l)["line_no"]: json.loads(l)["code"]
       for l in open(sys.argv[2]) if l.strip()}
assert set(inj) == set(led), "anomaly coverage mismatch"
assert all(inj[k] == led[k] for k in inj), "anomaly code mismatch"
print(f"   {len(led)} anomalies: injected == ledger, all codes match")
PY

echo ">> [4] throughput and memory budget"
RATIO=$(awk -v s="$SEQ_SEC" -v p="$PAR_SEC" 'BEGIN{printf "%.4f", s/p}')
PCT=$(awk -v r="$RATIO" 'BEGIN{printf "%.1f", r*100}')
echo "   sequential=${SEQ_SEC}s rss=${SEQ_RSS}KB | parallel=${PAR_SEC}s rss=${PAR_RSS}KB"
echo "   parallel throughput = ${PCT}% of baseline (requirement >= 85%)"
awk -v r="$RATIO" 'BEGIN{if (r < 0.85) exit 1}'
if [ "$PAR_RSS" -gt "$MEM_LIMIT_KB" ]; then
  echo "   RSS ${PAR_RSS}KB exceeds 512 MiB budget" >&2
  exit 1
fi
if [ "$SEQ_RSS" -gt "$MEM_LIMIT_KB" ]; then
  echo "   baseline RSS ${SEQ_RSS}KB exceeds 512 MiB budget" >&2
  exit 1
fi
echo "   memory within 512 MiB budget"

echo
echo "ALL CHECKS PASSED"
