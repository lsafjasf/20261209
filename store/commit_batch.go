package store

import (
	"bytes"
	"encoding/gob"
)

type prepared struct {
	p       *pending
	cmdID   uint64
	version uint64
	outcome fenceOutcome
}

// commitBatch durably applies one batch with a single WAL fsync.
//
// Order per record:
//  1. choose cmdID/version behind the mutex and evaluate the object fence;
//  2. append every WAL frame and fsync the segment once for the batch;
//  3. install object files (atomic temp-file + rename + dir fsync);
//  4. publish in-memory metadata, refresh the bounded LRU, answer clients.
//
// A crash between steps 2 and 3 leaves an orphaned WAL record whose payload
// is replayed through the same fence, so it can never create a duplicate
// visible write or clobber a newer object.
func (s *Store) commitBatch(batch []*pending) {
	s.mu.Lock()
	prep := make([]prepared, 0, len(batch))
	for _, p := range batch {
		id := s.nextID
		s.nextID++
		outcome, err := evaluateFence(s.root, p.cmd.Key,
			p.tokenHash, p.dataHash)
		if err != nil {
			s.resolveErrorLocked(p, err)
			continue
		}
		// Only genuinely new content consumes an object version. A skipped
		// retry carries the version of the object it duplicates.
		version := uint64(0)
		if outcome == fenceApply {
			version = 1
			if meta, ok := s.objects[p.cmd.Key]; ok {
				version = meta.version + 1
			}
		} else if meta, ok := s.objects[p.cmd.Key]; ok {
			version = meta.version
		} else {
			disk, _, derr := readObject(s.root, p.cmd.Key)
			if derr != nil {
				s.resolveErrorLocked(p, derr)
				continue
			}
			version = disk.Version
		}
		prep = append(prep, prepared{
			p: p, cmdID: id, version: version, outcome: outcome,
		})
	}
	s.mu.Unlock()

	frames := make([][]byte, 0, len(prep))
	for _, pr := range prep {
		rec := walRecord{
			CmdID:     pr.cmdID,
			Key:       pr.p.cmd.Key,
			Version:   pr.version,
			TokenHash: pr.p.tokenHash,
			DataHash:  pr.p.dataHash,
			Payload:   pr.p.cmd.Payload,
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(rec); err != nil {
			s.resolveError(pr.p, err)
			continue
		}
		frames = append(frames, encodeFrame(frameTypeRecord, buf.Bytes()))
	}

	if s.commitHook != nil {
		s.commitHook()
	}
	if len(frames) > 0 {
		if err := s.wal.appendBatch(frames); err != nil {
			for _, pr := range prep {
				s.resolveError(pr.p, err)
			}
			return
		}
	}

	s.mu.Lock()
	for _, pr := range prep {
		p := pr.p
		hdr := ObjectHeader{
			Version:   pr.version,
			CmdID:     pr.cmdID,
			TokenHash: p.tokenHash,
			DataHash:  p.dataHash,
		}
		if pr.outcome == fenceApply {
			if err := installObject(s.root, p.cmd.Key, hdr,
				p.cmd.Payload); err != nil {
				s.resolveErrorLocked(p, err)
				continue
			}
			s.visibleWrites.Add(1)
			s.objects[p.cmd.Key] = &objectMeta{
				version:   pr.version,
				cmdID:     pr.cmdID,
				tokenHash: p.tokenHash,
				dataHash:  p.dataHash,
			}
		}
		s.rememberLocked(p.tokenHash, p.cmd.Key, p.dataHash,
			pr.version, pr.cmdID)
		// The holder is the first submission of this token; every
		// additional waiter is a retried/duplicated submission. When the
		// object fence skipped the write, even the holder gets Duplicate.
		statuses := make([]Status, len(p.waiters))
		for i := range statuses {
			statuses[i] = StatusDuplicate
		}
		if pr.outcome == fenceApply {
			statuses[0] = StatusApplied
		}
		s.resolveLocked(p, pr, statuses)
		s.sinceSnapshot++
	}
	needCheckpoint := s.sinceSnapshot >= s.cfg.SnapshotEvery
	s.mu.Unlock()

	if needCheckpoint {
		s.checkpoint()
	}
}

func (s *Store) resolveError(p *pending, err error) {
	s.mu.Lock()
	s.resolveErrorLocked(p, err)
	s.mu.Unlock()
}

// resolveErrorLocked removes the inflight registration so the client's next
// retry is treated as a fresh, safe attempt rather than joining a dead one.
func (s *Store) resolveErrorLocked(p *pending, err error) {
	delete(s.inflight, p.tokenHash)
	for _, ch := range p.waiters {
		ch <- Result{Status: StatusRejected, Key: p.cmd.Key, Err: err}
	}
}

func (s *Store) resolveLocked(p *pending, pr prepared, statuses []Status) {
	delete(s.inflight, p.tokenHash)
	for i, ch := range p.waiters {
		ch <- Result{
			Status:  statuses[i],
			Key:     p.cmd.Key,
			Version: pr.version,
			CmdID:   pr.cmdID,
			Payload: p.cmd.Payload,
		}
	}
}
