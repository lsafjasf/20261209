# 20261209

Repository initialized for 20261209.

## Columnar filter engine

`columnar.py` implements null-safe, stats-safe block pruning for columnar data:

- NULL/NaN cells never match comparison predicates (SQL three-valued logic);
  `is_null` / `is_not_null` are answered from `null_count` alone.
- Block stats are used for pruning only after structural validation
  (`min <= max`, counts in range, no NaN bounds). Abnormal stats blocks are
  never trusted and never skipped: they are rescanned once and self-healed.
- Blocks are immutable, so verified stats stay valid: scanned blocks are
  verified opportunistically, and ~1/10 of unverified pruned blocks are
  audited per query (within the +10% scan allowance) to catch
  valid-looking but lying stats.

Run the correctness / scan-volume / tail-latency (p99 < 150 ms) tests:

```sh
python3 -m unittest test_columnar -v
```
