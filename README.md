# 20261209

Repository initialized for 20261209.

## Crash-safe recovery (`src/recovery`)

Fixes two recovery bugs: duplicate re-execution of completed operations and
skipped records after a crash.

Root causes and fixes:

- **Duplicate side effects**: recovery used to replay from a stale resume
  pointer without consulting a durable completion record. Now every finished
  seq is journaled (flush + fsync) before the processor moves on, and recovery
  skips anything already journaled (`src/recovery/store.py`,
  `src/recovery/processor.py`).
- **Skipped records**: the resume pointer used to advance before effects were
  durable. Now completion is persisted before visible progress, and recovery
  re-executes every record in the durable input log that is not marked
  complete. The sink's at-most-once semantics (unchanged) make re-execution of
  in-flight ops safe.

Constraints:

- **Recovery < 15 s**: recovery loads one compact checkpoint plus a journal
  tail bounded by `checkpoint_every` entries; cost is independent of total
  history. Checkpoints are written to a temp file, fsynced, then atomically
  renamed; the journal is truncated only after the rename.
- **Storage overhead <= 10%**: steady-state extra state is one watermark, a
  small out-of-order tail set, and at most `checkpoint_every` 8-byte journal
  entries - bounded and independent of history length.

Run the tests (crash injection at every point, recovery-during-recovery,
out-of-order completion, torn checkpoint, 15 s and 10% constraints):

```sh
python3 -m unittest discover -s tests -v
```
