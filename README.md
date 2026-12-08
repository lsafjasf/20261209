# 20261209

Repository initialized for 20261209.

## Race-safe versioned store (`src/versioned`)

Fixes two races between historical-version restore and concurrent writes:
confirmed versions disappearing, and delete markers being overwritten back by
stale writes.

Root causes and fixes:

- **Confirmed versions lost on restore**: restore used to rewrite history in
  place (read version list, write back the old state), clobbering any write
  confirmed in between. Now restore is append-only and serialized per key: it
  appends a new version copying the target's bytes while holding the key lock
  (`src/versioned/store.py` `VersionedStore.restore`). A concurrent confirmed
  put linearizes before the restore (stays in history, restorable) or after
  it (becomes the new latest) - never silently dropped.
- **Delete marker overwritten by stale writes**: a write prepared before a
  delete could commit after it, resurrecting the key. Now delete and restore
  are invalidating barriers that bump the key's epoch, and two-phase writes
  (`begin_write` -> `put(token=...)`) commit only if epoch and next seq are
  unchanged; a stale write is rejected with `StaleWriteError` instead of
  landing on top of the tombstone.

Delete vs retention (semantics are NOT exchanged):

- `delete` is purely logical: it appends a tombstone version; history stays
  restorable until retention evicts it.
- Retention (`keep_last` window) is purely physical: it trims the oldest
  versions but never the latest one, so a visible tombstone is never trimmed
  (no resurrection) and a live key is never deleted by compaction.

Constraints:

- **Version errors = 0, retention errors = 0**: per-key locks give a
  linearizable append-only history per key; the stress suites count both
  error classes explicitly and assert zero.
- **Restore < 2 s**: restore is O(1) (one indexed lookup + one append),
  independent of history length; it only waits for the in-flight op on the
  same key (the allowed ~100 ms under a write burst).
- **Metadata growth <= 10% of data**: fixed 16-byte header per retained
  version + 32 bytes per key, and the retention window bounds how many
  versions are kept.

Run the tests (race injection, stress invariants, retention rules, 2 s and
10% constraints):

```sh
python3 -m unittest discover -s tests -v
```
