// Package mvcc implements a multi-version key-value store with snapshot
// isolation. Long-running scans read from a registered snapshot, so a
// single scan never mixes values from different commits and never misses
// objects that existed at snapshot time, even while a background GC
// reclaims old versions concurrently.
package mvcc

import (
	"sort"
	"sync"
	"sync/atomic"
)

// Version is one committed version of a key.
type Version struct {
	TS      uint64 // commit timestamp
	Value   []byte
	Deleted bool // tombstone
}

// chain holds versions of one key, newest first.
type chain struct {
	versions []Version
}

// visibleAt returns the newest version with TS <= ts.
// Versions are stored newest-first, so the first match wins.
func (c *chain) visibleAt(ts uint64) (Version, bool) {
	for _, v := range c.versions {
		if v.TS <= ts {
			return v, true
		}
	}
	return Version{}, false
}

// Store is a multi-version key-value store.
type Store struct {
	mu     sync.RWMutex
	data   map[string]*chain
	nextTS atomic.Uint64

	snapMu    sync.Mutex
	snapshots map[uint64]uint64 // snapshot id -> read timestamp
	nextSnap  atomic.Uint64
}

// NewStore creates an empty store.
func NewStore() *Store {
	return &Store{
		data:      make(map[string]*chain),
		snapshots: make(map[uint64]uint64),
	}
}

// Snapshot is a consistent read view of the store at a fixed timestamp.
// It must be released with Close so the GC can reclaim old versions.
type Snapshot struct {
	store  *Store
	id     uint64
	readTS uint64
	closed atomic.Bool
}

// Begin opens a new snapshot at the current commit timestamp.
//
// The read timestamp is captured while holding the store read lock, so
// every commit with TS <= readTS has fully completed, and the snapshot
// is registered before the lock is released. Because the GC computes
// its safe horizon under snapMu and cannot observe a state where this
// snapshot is unregistered but a later commit has completed, versions
// visible at readTS can never be reclaimed out from under us.
func (s *Store) Begin() *Snapshot {
	id := s.nextSnap.Add(1)
	s.mu.RLock()
	ts := s.nextTS.Load()
	s.snapMu.Lock()
	s.snapshots[id] = ts
	s.snapMu.Unlock()
	s.mu.RUnlock()
	return &Snapshot{store: s, id: id, readTS: ts}
}

// Close deregisters the snapshot, allowing the GC to advance the safe
// reclamation horizon past this snapshot's read timestamp.
func (sn *Snapshot) Close() {
	if sn.closed.CompareAndSwap(false, true) {
		sn.store.snapMu.Lock()
		delete(sn.store.snapshots, sn.id)
		sn.store.snapMu.Unlock()
	}
}

// ReadTS returns the snapshot's read timestamp.
func (sn *Snapshot) ReadTS() uint64 { return sn.readTS }

// Get returns the value of key visible to this snapshot.
func (sn *Snapshot) Get(key string) ([]byte, bool) {
	s := sn.store
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.data[key]
	if !ok {
		return nil, false
	}
	v, ok := c.visibleAt(sn.readTS)
	if !ok || v.Deleted {
		return nil, false
	}
	return v.Value, true
}

// GetManyChunkSize bounds how many keys are read under a single read
// lock acquisition, so a long scan neither starves writers nor queues
// behind them one lock acquisition at a time.
const GetManyChunkSize = 256

// GetMany reads every key in keys at the snapshot's read timestamp,
// acquiring the read lock once per GetManyChunkSize keys. It returns
// the visible values plus the list of keys that were not visible
// (missing or deleted at readTS).
func (sn *Snapshot) GetMany(keys []string) (values map[string][]byte, missing []string) {
	s := sn.store
	values = make(map[string][]byte, len(keys))
	for start := 0; start < len(keys); start += GetManyChunkSize {
		end := start + GetManyChunkSize
		if end > len(keys) {
			end = len(keys)
		}
		s.mu.RLock()
		for _, k := range keys[start:end] {
			c, ok := s.data[k]
			if !ok {
				missing = append(missing, k)
				continue
			}
			v, ok := c.visibleAt(sn.readTS)
			if !ok || v.Deleted {
				missing = append(missing, k)
				continue
			}
			values[k] = v.Value
		}
		s.mu.RUnlock()
	}
	return values, missing
}

// Keys returns the sorted set of keys that exist in the store at the
// snapshot's read timestamp. The raw key list is captured under a short
// read lock, then visibility is checked in chunks so a long scan never
// holds the lock long enough to stall writers (and, through writer
// queuing, other readers). Versions visible at readTS cannot be
// reclaimed while this snapshot is registered, so the chunked filter is
// exactly as consistent as filtering under a single lock hold.
func (sn *Snapshot) Keys() []string {
	s := sn.store
	s.mu.RLock()
	raw := make([]string, 0, len(s.data))
	for k := range s.data {
		raw = append(raw, k)
	}
	s.mu.RUnlock()

	keys := make([]string, 0, len(raw))
	for start := 0; start < len(raw); start += GetManyChunkSize {
		end := start + GetManyChunkSize
		if end > len(raw) {
			end = len(raw)
		}
		s.mu.RLock()
		for _, k := range raw[start:end] {
			c, ok := s.data[k]
			if !ok {
				continue
			}
			if v, ok := c.visibleAt(sn.readTS); ok && !v.Deleted {
				keys = append(keys, k)
			}
		}
		s.mu.RUnlock()
	}
	sort.Strings(keys)
	return keys
}

// Commit applies a batch of writes atomically at a new commit timestamp.
// Each write is a key/value pair; a nil value deletes the key.
//
// The timestamp is allocated inside the write lock so that version
// chains are always ordered newest-first by TS; both visibility checks
// and GC compaction rely on that invariant.
func (s *Store) Commit(writes map[string][]byte) uint64 {
	s.mu.Lock()
	ts := s.nextTS.Add(1)
	for k, v := range writes {
		c := s.data[k]
		if c == nil {
			c = &chain{}
			s.data[k] = c
		}
		ver := Version{TS: ts, Value: v, Deleted: v == nil}
		c.versions = append([]Version{ver}, c.versions...)
	}
	s.mu.Unlock()
	return ts
}

// safeHorizon returns the oldest timestamp still visible to any active
// snapshot. Versions strictly older than the horizon and shadowed by a
// newer version at or below the horizon may be reclaimed.
func (s *Store) safeHorizon() uint64 {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if len(s.snapshots) == 0 {
		return s.nextTS.Load()
	}
	min := uint64(^uint64(0))
	for _, ts := range s.snapshots {
		if ts < min {
			min = ts
		}
	}
	return min
}

// gcSwapBatch bounds how many chain replacements happen under a single
// write lock acquisition, keeping GC lock holds O(1) regardless of how
// many versions are being reclaimed.
const gcSwapBatch = 64

// GC reclaims versions no snapshot can observe, processing at most
// maxKeys chains per call. Compaction runs without any lock: commits
// only ever prepend a freshly allocated slice, so a chain snapshot
// taken under the read lock is immutable. The compacted result is
// swapped in under a short write lock, skipped if a commit raced us.
// Because neither phase holds the lock while walking versions, GC can
// lag arbitrarily far behind writers without raising read latency.
func (s *Store) GC(maxKeys int) (reclaimed int) {
	horizon := s.safeHorizon()

	s.mu.RLock()
	keys := make([]string, 0, len(s.data))
	for k := range s.data {
		keys = append(keys, k)
	}
	s.mu.RUnlock()

	if maxKeys > 0 && len(keys) > maxKeys {
		keys = keys[:maxKeys]
	}

	type swap struct {
		key    string
		kept   []Version
		oldLen int
		headTS uint64
	}
	pending := make([]swap, 0, gcSwapBatch)
	flush := func() {
		if len(pending) == 0 {
			return
		}
		s.mu.Lock()
		for _, p := range pending {
			c := s.data[p.key]
			if c == nil || len(c.versions) != p.oldLen ||
				(len(c.versions) > 0 && c.versions[0].TS != p.headTS) {
				continue // a commit raced us; retry next pass
			}
			if len(p.kept) == 0 {
				delete(s.data, p.key)
			} else {
				c.versions = p.kept
			}
			reclaimed += p.oldLen - len(p.kept)
		}
		s.mu.Unlock()
		pending = pending[:0]
	}

	for _, k := range keys {
		s.mu.RLock()
		c := s.data[k]
		var src []Version
		if c != nil {
			src = c.versions
		}
		s.mu.RUnlock()
		if len(src) == 0 {
			continue
		}
		kept := compact(src, horizon)
		if len(kept) == len(src) {
			continue
		}
		pending = append(pending, swap{key: k, kept: kept, oldLen: len(src), headTS: src[0].TS})
		if len(pending) >= gcSwapBatch {
			flush()
		}
	}
	flush()
	return reclaimed
}

// compact drops versions that no snapshot at or after horizon can see:
// keep every version with TS > horizon, plus the single newest version
// with TS <= horizon (the one those snapshots read), unless it is a
// tombstone, in which case the key can disappear entirely.
func compact(versions []Version, horizon uint64) []Version {
	kept := make([]Version, 0, len(versions))
	keptBelow := false
	for _, v := range versions {
		if v.TS > horizon {
			kept = append(kept, v)
			continue
		}
		if !keptBelow {
			keptBelow = true
			if !v.Deleted {
				kept = append(kept, v)
			}
		}
	}
	return kept
}

// ChainLen returns the number of retained versions for key (for tests
// and metrics).
func (s *Store) ChainLen(key string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if c, ok := s.data[key]; ok {
		return len(c.versions)
	}
	return 0
}

// TotalVersions returns the total number of retained versions (metric).
func (s *Store) TotalVersions() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, c := range s.data {
		n += len(c.versions)
	}
	return n
}
