package store

// checkpoint compacts bounded state into a snapshot and truncates old WAL
// segments. It keeps the dedup table at most MaxRecent entries regardless
// of how many distinct commands (or retries) have been processed.
//
// Crash ordering is deliberate:
//  1. rotate WAL so every pre-checkpoint record lives in old segments;
//  2. fsync and publish the snapshot atomically (temp file + rename);
//  3. only then delete segments the snapshot already covers.
//
// A crash at any point leaves a store that replays correctly.
func (s *Store) checkpoint() error {
	s.mu.Lock()
	st := &snapshotState{
		NextCmdID: s.nextID,
		Objects:   make(map[string]objectSnapshot, len(s.objects)),
		Recent:    make([]lruEntrySnapshot, 0, len(s.recent)),
	}
	for key, meta := range s.objects {
		st.Objects[key] = objectSnapshot{
			Version:   meta.version,
			CmdID:     meta.cmdID,
			TokenHash: meta.tokenHash,
			DataHash:  meta.dataHash,
		}
	}
	for e := s.lru.Front(); e != nil; e = e.Next() {
		ent := e.Value.(*lruEntry)
		st.Recent = append(st.Recent, lruEntrySnapshot{
			TokenHash: ent.tokenHash,
			CmdID:     ent.cmdID,
			Key:       ent.key,
			DataHash:  ent.dataHash,
			Version:   ent.version,
		})
	}
	s.mu.Unlock()

	nextSeq, err := s.wal.rotate()
	if err != nil {
		return err
	}
	st.NextWalSeq = nextSeq
	if err := writeSnapshot(s.root, st); err != nil {
		return err
	}
	if err := deleteSegmentsBefore(s.root, nextSeq); err != nil {
		return err
	}

	s.mu.Lock()
	s.sinceSnapshot = 0
	s.mu.Unlock()
	return nil
}

// Close drains queued commands, takes a final checkpoint and releases files.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrStoreClosed
	}
	s.closed = true
	s.mu.Unlock()
	s.signal()
	s.wg.Wait()

	var firstErr error
	// The committer has exited, so no concurrent WAL writer remains.
	if err := s.checkpoint(); err != nil {
		firstErr = err
	}
	if err := s.wal.close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// RecentSize exposes the bounded dedup-table size for tests and metrics.
func (s *Store) RecentSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.recent)
}
