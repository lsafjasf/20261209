# 20261209

Repository initialized for 20261209.

## Upload lifecycle (`upload_store/`)

Chunked content-addressed object store with a safe upload lifecycle:

- **Atomic visibility** — the manifest is kept complete on disk during
  the upload and committed with a single `os.replace` in `finalize()`,
  so interrupted uploads never appear in `list_objects()`/`read_object()`.
- **Deduplication** — chunks and objects are content-addressed
  (SHA-256), so concurrent uploads of identical content converge to one
  object and one copy of the bytes.
- **Bounded temporary space** — staging is limited by a 256 MiB quota
  with backpressure, aborts release quota immediately, a janitor thread
  reclaims scratch dirs, and `gc()` deletes chunks orphaned by failed
  uploads.

```python
from upload_store import ObjectStore

store = ObjectStore("/var/lib/objects")
object_id = store.upload(chunk_iter)   # begin/write/finalize
data = store.read_object(object_id)
```

## Verification

```sh
python3 -m unittest discover -s tests   # 13 lifecycle tests
python3 bench_1gb.py                    # 1 GiB benchmark -> artifacts/bench_1gb.json
```

The benchmark checks: throughput slowdown vs. a naive baseline <= 10%,
commit tail delay <= 20%, peak extra disk <= 256 MiB, peak RSS growth
<= 256 MiB.  Note: use a scratch dir on a real filesystem (the default
`.bench-tmp-*` next to the script); tmpfs `/tmp` would count against RAM.
