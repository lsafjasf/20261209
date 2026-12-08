# 20261209

Repository initialized for 20261209.

## Concurrent-safe object reclamation

`object_store.py` implements an object store whose garbage collector is
safe against concurrent deletes/scans:

- Incremental tri-color mark-and-sweep with a Dijkstra insertion write
  barrier: any mutation that makes an object reachable mid-cycle
  (`create` / `create_linked` / `add_root` / `add_ref`) shades it gray,
  so the marker always visits it before the sweep.
- The sweep runs only after the mark work list is empty, inside the same
  lock acquisition, so no mutation can interleave between "marking done"
  and "sweep".
- Marking holds the lock only in small slices; deletions proceed
  concurrently. The scan always covers the full root set — throughput is
  never bought by narrowing the checked scope.

`stress_test.py` verifies the hard requirements under concurrent load:
zero false deletions of in-use objects and < 5% final waste.

```sh
python3 stress_test.py --impl safe              # must PASS
python3 stress_test.py --impl unsafe            # buggy baseline, must FAIL
```
