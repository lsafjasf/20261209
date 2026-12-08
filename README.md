# 20261209

Chunked backup engine with correct status semantics, idempotent retries,
and hard resource caps.

## Guarantees

- **Status**: a run reports `success` only when every chunk is committed and
  verified; any failed or missing step (including plan/source errors) makes
  the run `failed` and the CLI exits non-zero.
- **Retry**: artifacts are committed atomically (tmp + rename) and recorded
  in a manifest with sha256. Retries skip chunks already in the manifest, so
  duplicate artifacts never appear and healthy chunks are never re-uploaded.
- **Bandwidth**: a process-wide token bucket caps aggregate upload throughput
  across all workers (default 500 MiB/s).
- **Temp disk**: a shared budget caps staged bytes (default 20 GiB);
  `chunk_size * workers` must not exceed it, and staged files are always
  cleaned up. A 100 GB backup finishes within 120% of the
  `size / bandwidth` baseline (verified by `test_hundred_gb_time_budget`).

## Usage

```sh
python3 -m backup.cli SOURCE DEST_DIR --temp-dir DIR \
    --chunk-size 1073741824 --workers 4 \
    --bandwidth 524288000 --temp-limit 21474836480
```

## Tests

```sh
python3 -m unittest discover -s tests -v
```
