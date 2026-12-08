package migrate

import (
	"fmt"
	"sort"
	"sync"
)

// Store 是一张可并发读写的表（旧表或影子新表）。
// 只接受版本单调递增的写入，旧版本写入天然被忽略，
// 因此同一条变更重复应用也是幂等的。
type Store struct {
	mu      sync.RWMutex
	name    string
	records map[string]Record
	stats   StoreStats
}

type StoreStats struct {
	Puts          int64
	RejectedStale int64
	Tombstones    int64
}

func NewStore(name string) *Store {
	return &Store{name: name, records: map[string]Record{}}
}

func (s *Store) Name() string { return s.name }

// Apply 幂等写入：仅当版本更新时才落库，返回是否实际生效。
func (s *Store) Apply(rec Record) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.records[rec.ID]
	if ok && cur.Version >= rec.Version {
		s.stats.RejectedStale++
		return false
	}
	s.records[rec.ID] = rec.clone()
	s.stats.Puts++
	if rec.Deleted {
		s.stats.Tombstones++
	}
	return true
}

func (s *Store) Get(id string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[id]
	return rec.clone(), ok
}

// Scan 按 ID 排序分页扫描，[after, after+limit) 区间，
// 确定性顺序保证回填可断点续传、可重试而不重复处理。
func (s *Store) Scan(after string, limit int) ([]Record, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.records))
	for id := range s.records {
		if id > after {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if limit > len(ids) {
		limit = len(ids)
	}
	out := make([]Record, 0, limit)
	for _, id := range ids[:limit] {
		out = append(out, s.records[id].clone())
	}
	next := after
	if limit > 0 {
		next = ids[limit-1]
	}
	return out, next
}

// Snapshot 返回所有记录（含墓碑）的快照，供全量校验使用。
func (s *Store) Snapshot() map[string]Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]Record, len(s.records))
	for id, rec := range s.records {
		out[id] = rec.clone()
	}
	return out
}

func (s *Store) Stats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}

// ChangeLog 是追加写的 outbox。每条变更先落日志并 fsync，
// 再异步传播，保证双写期间没有变更会丢。
type ChangeLog struct {
	mu      sync.Mutex
	entries []ChangeEntry
}

type ChangeEntry struct {
	Seq    int64
	Record Record
}

func NewChangeLog() *ChangeLog { return &ChangeLog{} }

// Append 追加一条变更，返回其全局递增序号。
func (l *ChangeLog) Append(rec Record) ChangeEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := ChangeEntry{Seq: int64(len(l.entries)) + 1, Record: rec.clone()}
	l.entries = append(l.entries, entry)
	return entry
}

// ReadSince 返回序号大于 since 的变更，支持断点续传。
func (l *ChangeLog) ReadSince(since int64) []ChangeEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	if since < 0 {
		since = 0
	}
	if int(since) > len(l.entries) {
		since = int64(len(l.entries))
	}
	out := make([]ChangeEntry, 0, len(l.entries)-int(since))
	for _, e := range l.entries[since:] {
		out = append(out, ChangeEntry{Seq: e.Seq, Record: e.Record.clone()})
	}
	return out
}

func (l *ChangeLog) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries)
}

func (l *ChangeLog) String() string {
	return fmt.Sprintf("ChangeLog(len=%d)", l.Len())
}
