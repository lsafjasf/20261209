# 20261209

Repository initialized for 20261209.

## arctool

Resilient, resource-bounded archive packer/extractor.

### Features

- **Corruption isolation** — every block is independently framed (magic +
  length + CRC-32) and indexed in a footer. A damaged block only fails the
  entry it belongs to; all healthy entries are still extracted. If the
  footer itself is destroyed, the extractor falls back to a resynchronising
  scan for block magics.
- **No half-finished output** — entries are written to hidden
  `.<name>.part-<pid>` files and atomically `os.replace()`d into place only
  when complete. Failures delete the partial; startup sweeps stale partials
  from previous crashed runs, so incomplete output is never left visible.
- **Bounded memory** — payloads stream through fixed 1 MiB chunks
  (`zlib.decompressobj` with `max_length`), so nested/bomb payloads cannot
  inflate memory. Nested archives are read back from disk, never buffered.
- **Bounded temp disk** — outstanding partial bytes are accounted against a
  shared budget (default 2 GiB) across all nesting levels; exceeding it
  fails the offending entry gracefully instead of filling the disk.
- **Nested archives** — entries that are themselves arctool archives are
  recursively unpacked into `<name>.unpacked/`, with a recursion depth cap
  (default 8) and an optional expansion-ratio guard.
- **Parallelism knob** — `--workers` (default 4). Dropping to 3 workers
  (~20%) keeps 10 GB unpacks well inside the 512 MB / 2 GiB budgets.

### Usage

```sh
python3 -m arctool pack out.arc <files/dirs...>
python3 -m arctool unpack out.arc -o outdir [--workers N] [--temp-budget BYTES]
```

`unpack` exits 0 when everything extracted, 1 if any entry failed (failures
are listed on stderr; healthy entries are still written).

### Tests

```sh
python3 -m unittest discover -s tests -v   # fast suite
ARCTOOL_BIG=1 python3 -m unittest tests.test_big -v   # 10 GB benchmark
```

Latest 10 GB benchmark on this machine: 10.9 s vs 17.8 s naive baseline
(0.62x, limit 1.5x), 26 MB peak RSS (limit 512 MB), temp disk capped at
2 GiB by the budget.
