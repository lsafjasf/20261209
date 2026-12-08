package store

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
)

// rememberLocked inserts or refreshes a committed token in the bounded LRU.
// Caller must hold s.mu.
func (s *Store) rememberLocked(h [32]byte, key string, dh [32]byte,
	version, cmdID uint64) {
	if ent, ok := s.recent[h]; ok {
		ent.key = key
		ent.dataHash = dh
		ent.version = version
		ent.cmdID = cmdID
		s.lru.MoveToBack(ent.elem)
		return
	}
	ent := &lruEntry{
		tokenHash: h,
		key:       key,
		dataHash:  dh,
		version:   version,
		cmdID:     cmdID,
	}
	ent.elem = s.lru.PushBack(ent)
	s.recent[h] = ent
	for len(s.recent) > s.cfg.MaxRecent {
		front := s.lru.Front()
		old := front.Value.(*lruEntry)
		s.lru.Remove(front)
		delete(s.recent, old.tokenHash)
	}
}

// recentSize is the current dedup-table size (bounded by MaxRecent).
func (s *Store) recentSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recent)
}

// VisibleWrites is the total number of distinct, durable object installs
// observed by the store since it was created. Retries never increment it.
func (s *Store) VisibleWrites() int64 {
	return s.visibleWrites.Load()
}

// Get returns the current payload and version for a key.
func (s *Store) Get(key string) (payload []byte, version uint64, err error) {
	hdr, payload, err := readObject(s.root, key)
	if err != nil {
		return nil, 0, err
	}
	return payload, hdr.Version, nil
}

func hashToken(t []byte) [32]byte { return sha256.Sum256(t) }
func hashData(p []byte) [32]byte  { return sha256.Sum256(p) }

func newToken() [32]byte {
	var t [32]byte
	if _, err := rand.Read(t[:]); err != nil {
		panic(fmt.Sprintf("idempotentstore: random source failed: %v", err))
	}
	return t
}
