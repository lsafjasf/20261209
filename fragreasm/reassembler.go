package fragreasm

import (
	"fmt"
	"sync"
	"time"
)

const (
	messageOverheadBytes = 160
	spanBytes            = 8
)

type span struct {
	start uint32
	end   uint32
}

type pendingMessage struct {
	id        uint64
	total     uint32
	buf       []byte
	spans     []span
	covered   uint32
	fragments int
	deadline  time.Time
	heapIndex int
}

func (p *pendingMessage) accountedBytes() int {
	return len(p.buf) + messageOverheadBytes + cap(p.spans)*spanBytes
}

type activeFrame struct {
	hdr       FrameHeader
	remaining uint32
	copied    uint32
	pm        *pendingMessage
	duplicate bool
}

// Reassembler owns all decoding state for exactly one connection. Sweep,
// Stats, and Close may be called from other goroutines. Feed calls must be
// serialized in stream order: the mutex prevents races but cannot recover a
// byte order that concurrent callers never supplied. Handlers run under the
// connection lock and must not re-enter this object.
type Reassembler struct {
	mu sync.Mutex

	cfg Config
	h   Handler

	header     [HeaderSize]byte
	headerFill int
	cur        *activeFrame

	pending             map[uint64]*pendingMessage
	order               deadlineHeap
	pendingBytes        int
	pendingBytesPayload int
	pendingCount        int
	highBytes           int
	highMessages        int

	nextSweep time.Time
	broken    error
	closed    bool
	stats     Stats
}

// New creates a per-connection reassembler. The handler must be non-nil.
func New(cfg Config, h Handler) (*Reassembler, error) {
	if h == nil {
		return nil, fmt.Errorf("fragreasm: handler must not be nil")
	}
	normalized, err := cfg.normalized()
	if err != nil {
		return nil, err
	}
	return &Reassembler{
		cfg:     normalized,
		h:       h,
		pending: make(map[uint64]*pendingMessage, 16),
	}, nil
}

// Feed consumes one arbitrary chunk of the byte stream. Bytes need not align
// with frame or fragment boundaries. Complete messages are passed to the
// handler before Feed returns. A nil return means every byte was consumed.
//
// A malformed header is a fatal synchronisation loss: pending fragments are
// released, no partial message is delivered, and the connection should be
// closed. Per-message violations (oversize, overlapping fragments, or budget
// pressure) drop only the affected logical message and keep parsing.
func (r *Reassembler) Feed(chunk []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return ErrClosed
	}
	if r.broken != nil {
		return r.broken
	}
	now := r.cfg.Clock()
	if r.nextSweep.IsZero() || !now.Before(r.nextSweep) {
		r.sweepLocked(now)
	}
	if r.cur != nil && r.cur.pm != nil {
		r.touchPendingLocked(r.cur.pm, now)
	}

	pos := 0
	for pos < len(chunk) {
		if r.cur == nil {
			if r.headerFill < HeaderSize {
				n := minInt(HeaderSize-r.headerFill, len(chunk)-pos)
				copy(r.header[r.headerFill:], chunk[pos:pos+n])
				r.headerFill += n
				pos += n
				if r.headerFill < HeaderSize {
					continue
				}
			}
			hdr, err := decodeHeader(r.header[:])
			r.headerFill = 0
			if err != nil {
				r.failLocked(err)
				return err
			}
			if err := r.beginFrameLocked(hdr, now); err != nil {
				r.failLocked(err)
				return err
			}
			if r.cur == nil {
				continue
			}
		}

		if r.cur.remaining == 0 {
			if err := r.finishFrameLocked(now); err != nil {
				r.failLocked(err)
				return err
			}
			continue
		}
		n := minInt(int(r.cur.remaining), len(chunk)-pos)
		if n > 0 {
			if r.cur.pm != nil && !r.cur.duplicate {
				start := int(r.cur.hdr.FragmentOffset + r.cur.copied)
				dest := r.cur.pm.buf[start : start+n]
				copy(dest, chunk[pos:pos+n])
			}
			r.cur.copied += uint32(n)
			r.cur.remaining -= uint32(n)
			r.stats.InputBytes += uint64(n)
			pos += n
		}
		if r.cur.remaining == 0 {
			if err := r.finishFrameLocked(now); err != nil {
				r.failLocked(err)
				return err
			}
		}
	}
	return nil
}

// Sweep releases timed-out fragments even when no new data arrives. Callers
// that use Feed directly should invoke it periodically; ServeConn does this
// automatically with read deadlines.
func (r *Reassembler) Sweep() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.broken != nil {
		return
	}
	r.sweepLocked(r.cfg.Clock())
}

// Close releases every partial message and buffer owned by this connection.
// It is idempotent. Complete messages already delivered are unaffected.
func (r *Reassembler) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.releaseAllLocked(ErrConnectionClosed)
	r.closed = true
	r.cur = nil
	r.headerFill = 0
	return nil
}

// Stats returns a consistent snapshot of the connection counters.
func (r *Reassembler) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.stats
	s.PendingMessages = r.pendingCount
	s.PendingBytes = r.pendingBytes
	s.PendingPayloadBytes = r.pendingBytesPayload
	s.HighWaterPendingBytes = r.highBytes
	s.HighWaterPendingMsgs = r.highMessages
	s.Closed = r.closed
	s.Broken = r.broken != nil
	return s
}

func (r *Reassembler) beginFrameLocked(hdr FrameHeader, now time.Time) error {
	if err := r.validateFragment(hdr); err != nil {
		r.rejectFrameLocked(hdr, err, now)
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen}
		return nil
	}
	pm, alreadyReported, err := r.pendingForLocked(hdr, now)
	if err != nil {
		if alreadyReported {
			r.noteRejectedFrameLocked()
		} else {
			r.rejectFrameLocked(hdr, err, now)
		}
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen}
		return nil
	}
	if pm.fragments > r.cfg.MaxFragmentsPerMessage {
		r.dropPendingLocked(pm, ErrTooManyFragments, now)
		r.noteRejectedFrameLocked()
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen}
		return nil
	}
	if r.pendingBytes+spanBytes > r.cfg.MaxPendingBytes {
		if !r.makeRoomLocked(spanBytes, 0, pm, now) {
			r.dropPendingLocked(pm, ErrPendingLimit, now)
			r.noteRejectedFrameLocked()
			r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen}
			return nil
		}
	}
	beforeAccounted := pm.accountedBytes()
	newSpans, duplicate, coverage, err := pm.reserve(hdr.FragmentOffset, hdr.FragmentOffset+hdr.FragmentLen)
	if err != nil {
		r.dropPendingLocked(pm, err, now)
		r.noteRejectedFrameLocked()
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen}
		return nil
	}
	pm.spans = newSpans
	pm.covered += coverage
	r.pendingBytes += pm.accountedBytes() - beforeAccounted
	r.updateWatermarksLocked()
	if duplicate {
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen, pm: pm, duplicate: true}
	} else {
		r.cur = &activeFrame{hdr: hdr, remaining: hdr.FragmentLen, pm: pm}
	}
	r.touchPendingLocked(pm, now)
	if hdr.FragmentLen == 0 {
		return r.finishFrameLocked(now)
	}
	return nil
}

func (r *Reassembler) validateFragment(hdr FrameHeader) error {
	if hdr.TotalLen > r.cfg.MaxMessageSize {
		return ErrMessageTooLarge
	}
	if hdr.FragmentLen > r.cfg.MaxFragmentSize {
		return ErrFrameTooLarge
	}
	if hdr.FragmentOffset > hdr.TotalLen || hdr.FragmentLen > hdr.TotalLen-hdr.FragmentOffset {
		return ErrInvalidFragment
	}
	end := hdr.FragmentOffset + hdr.FragmentLen
	if hdr.First() != (hdr.FragmentOffset == 0) || hdr.Last() != (end == hdr.TotalLen) {
		return ErrInvalidFragment
	}
	if hdr.FragmentLen == 0 && hdr.TotalLen != 0 {
		return ErrInvalidFragment
	}
	return nil
}

func (r *Reassembler) finishFrameLocked(now time.Time) error {
	cur := r.cur
	r.cur = nil
	if cur == nil {
		return nil
	}
	if cur.pm == nil {
		return nil
	}
	r.stats.Frames++
	pm := cur.pm
	if pm.covered != pm.total {
		return nil
	}
	r.removePendingLocked(pm)
	r.stats.Messages++
	r.stats.PayloadBytes += uint64(len(pm.buf))
	msg := Message{ID: pm.id, Data: pm.buf}
	pm.buf = nil
	return r.h.OnMessage(msg)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
