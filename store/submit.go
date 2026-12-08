package store

import (
	"crypto/sha256"
	"errors"
	"time"
)

// drainTimer is a reusable, stopped timer used for batch wait windows.
type drainTimer struct {
	t *time.Timer
	c <-chan time.Time
}

func newDrainTimer() *drainTimer {
	t := time.NewTimer(time.Hour)
	if !t.Stop() {
		<-t.C
	}
	return &drainTimer{t: t}
}

func (d *drainTimer) start(wait time.Duration) {
	d.t.Reset(wait)
	d.c = d.t.C
}

func (d *drainTimer) stop() {
	if !d.t.Stop() {
		select {
		case <-d.t.C:
		default:
		}
	}
	d.c = nil
}

// Submit enqueues a write command. Concurrent or retried submissions that
// share the same idempotency token are coalesced: only the first one can
// produce a visible write; the rest wait for its result.
func (s *Store) Submit(cmd Command) Result {
	var tokenHash [32]byte
	if len(cmd.Token) > 0 {
		tokenHash = sha256.Sum256(cmd.Token)
	} else {
		tokenHash = newToken()
	}
	dataHash := hashData(cmd.Payload)
	ch := make(chan Result, 1)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Result{Status: StatusRejected, Err: ErrStoreClosed}
	}
	// Same logical command still in flight: join its waiters. A retry storm
	// therefore creates at most one pending entry and one durable write.
	if p, ok := s.inflight[tokenHash]; ok {
		p.waiters = append(p.waiters, ch)
		s.mu.Unlock()
		return <-ch
	}
	// Already committed and still inside the bounded dedup table.
	if ent, ok := s.recent[tokenHash]; ok {
		if ent.key != cmd.Key || ent.dataHash != dataHash {
			s.mu.Unlock()
			return Result{
				Status: StatusRejected,
				Key:    cmd.Key,
				Err:    errors.New("token reused with different key or payload"),
			}
		}
		s.mu.Unlock()
		return Result{
			Status:  StatusDuplicate,
			Key:     ent.key,
			Version: ent.version,
			CmdID:   ent.cmdID,
			Payload: cmd.Payload,
		}
	}
	p := &pending{
		cmd:       cmd,
		tokenHash: tokenHash,
		dataHash:  dataHash,
		waiters:   []chan Result{ch},
	}
	s.inflight[tokenHash] = p
	s.queued = append(s.queued, p)
	shouldWake := len(s.queued) == 1
	s.mu.Unlock()
	if shouldWake {
		s.signal()
	}
	return <-ch
}

func (s *Store) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// committer drains the shared queue. One goroutine is the sole mutator of
// object versions and the WAL, which gives every batch a total order.
func (s *Store) committer() {
	defer s.wg.Done()
	timer := newDrainTimer()
	for {
		s.mu.Lock()
		if s.closed && len(s.queued) == 0 {
			s.mu.Unlock()
			return
		}
		if len(s.queued) == 0 {
			s.mu.Unlock()
			select {
			case <-s.wake:
			}
			continue
		}
		n := len(s.queued)
		if n > s.cfg.MaxBatch {
			n = s.cfg.MaxBatch
		}
		batch := s.queued[:n]
		s.queued = s.queued[n:]
		waited := false
		if len(batch) < s.cfg.MaxBatch {
			timer.start(s.cfg.BatchMaxWait)
			waited = true
		}
		s.mu.Unlock()

		if waited {
			select {
			case <-timer.c:
			case <-s.wake:
				timer.stop()
			}
		}

		s.commitBatch(batch)
		s.signal()
	}
}
