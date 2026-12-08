package fragreasm

import (
	"container/heap"
	"errors"
	"sort"
	"time"
)

type deadlineHeap []*pendingMessage

func (h deadlineHeap) Len() int { return len(h) }

func (h deadlineHeap) Less(i, j int) bool {
	if h[i].deadline.Equal(h[j].deadline) {
		return h[i].id < h[j].id
	}
	return h[i].deadline.Before(h[j].deadline)
}

func (h deadlineHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *deadlineHeap) Push(x any) {
	pm := x.(*pendingMessage)
	pm.heapIndex = len(*h)
	*h = append(*h, pm)
}

func (h *deadlineHeap) Pop() any {
	old := *h
	n := len(old)
	pm := old[n-1]
	old[n-1] = nil
	pm.heapIndex = -1
	*h = old[:n-1]
	return pm
}

// reserve extends coverage by [start,end). It returns a new span slice,
// whether the interval was already covered, and how many new bytes are
// covered. Overlapping but non-identical data is rejected so a message can
// never be assembled from conflicting fragments.
func (p *pendingMessage) reserve(start, end uint32) ([]span, bool, uint32, error) {
	if start == end {
		return p.spans, len(p.spans) > 0 || p.total == 0, 0, nil
	}
	for _, s := range p.spans {
		if start < s.end && s.start < end {
			if start >= s.start && end <= s.end {
				return p.spans, true, 0, nil
			}
			return nil, false, 0, ErrConflictingFragment
		}
	}
	coverage := end - start
	if len(p.spans) == 0 {
		return []span{{start: start, end: end}}, false, coverage, nil
	}
	last := &p.spans[len(p.spans)-1]
	if start >= last.end {
		if start == last.end {
			last.end = end
			return p.spans, false, coverage, nil
		}
		return appendSpanExact(p.spans, span{start: start, end: end}), false, coverage, nil
	}
	if end == p.spans[0].start {
		p.spans[0].start = start
		return p.spans, false, coverage, nil
	}

	i := sort.Search(len(p.spans), func(i int) bool { return p.spans[i].start >= end })
	j := i
	newStart, newEnd := start, end
	if i > 0 && p.spans[i-1].end == start {
		i--
		newStart = p.spans[i].start
	}
	for j < len(p.spans) && p.spans[j].start == newEnd {
		newEnd = p.spans[j].end
		j++
	}
	rebuilt := make([]span, 0, i+1+len(p.spans)-j)
	rebuilt = append(rebuilt, p.spans[:i]...)
	rebuilt = append(rebuilt, span{start: newStart, end: newEnd})
	rebuilt = append(rebuilt, p.spans[j:]...)
	return rebuilt, false, coverage, nil
}

func appendSpanExact(old []span, s span) []span {
	next := make([]span, len(old)+1)
	copy(next, old)
	next[len(old)] = s
	return next
}

func (r *Reassembler) pendingForLocked(hdr FrameHeader, now time.Time) (*pendingMessage, bool, error) {
	if pm, ok := r.pending[hdr.MessageID]; ok {
		if pm.total != hdr.TotalLen {
			r.dropPendingLocked(pm, ErrConflictingFragment, now)
			return nil, true, ErrConflictingFragment
		}
		pm.fragments++
		return pm, false, nil
	}
	accounted := int(hdr.TotalLen) + messageOverheadBytes
	if accounted > r.cfg.MaxPendingBytes {
		return nil, false, ErrMessageTooLarge
	}
	if !r.makeRoomLocked(accounted, 1, nil, now) {
		return nil, false, ErrPendingLimit
	}
	pm := &pendingMessage{
		id:        hdr.MessageID,
		total:     hdr.TotalLen,
		buf:       make([]byte, hdr.TotalLen),
		fragments: 1,
		deadline:  now.Add(r.cfg.FragmentTimeout),
		heapIndex: -1,
	}
	r.pending[pm.id] = pm
	r.pendingCount++
	r.pendingBytes += accounted
	r.pendingBytesPayload += len(pm.buf)
	heap.Push(&r.order, pm)
	r.updateWatermarksLocked()
	return pm, false, nil
}

func (r *Reassembler) makeRoomLocked(need, addCount int, exclude *pendingMessage, now time.Time) bool {
	for {
		if r.pendingBytes+need <= r.cfg.MaxPendingBytes &&
			r.pendingCount+addCount <= r.cfg.MaxPendingMessages {
			return true
		}
		victim := r.oldestLocked(exclude)
		if victim == nil {
			return false
		}
		r.dropPendingLocked(victim, ErrQueueOverflow, now)
	}
}

func (r *Reassembler) oldestLocked(exclude *pendingMessage) *pendingMessage {
	var best *pendingMessage
	for _, pm := range r.pending {
		if pm == exclude {
			continue
		}
		if best == nil || pm.deadline.Before(best.deadline) ||
			(pm.deadline.Equal(best.deadline) && pm.id < best.id) {
			best = pm
		}
	}
	return best
}

func (r *Reassembler) touchPendingLocked(pm *pendingMessage, now time.Time) {
	if pm == nil || pm.heapIndex < 0 {
		return
	}
	pm.deadline = now.Add(r.cfg.FragmentTimeout)
	heap.Fix(&r.order, pm.heapIndex)
}

func (r *Reassembler) removePendingLocked(pm *pendingMessage) {
	if pm == nil {
		return
	}
	if pm.heapIndex >= 0 {
		heap.Remove(&r.order, pm.heapIndex)
		pm.heapIndex = -1
	}
	if _, ok := r.pending[pm.id]; ok {
		delete(r.pending, pm.id)
		r.pendingCount--
	}
	r.pendingBytes -= pm.accountedBytes()
	r.pendingBytesPayload -= len(pm.buf)
	if r.pendingBytes < 0 {
		r.pendingBytes = 0
	}
	if r.pendingBytesPayload < 0 {
		r.pendingBytesPayload = 0
	}
}

func (r *Reassembler) dropPendingLocked(pm *pendingMessage, reason error, now time.Time) {
	if pm == nil {
		return
	}
	id, total, covered := pm.id, pm.total, pm.covered
	r.removePendingLocked(pm)
	pm.buf = nil
	pm.spans = nil
	r.stats.DroppedMessages++
	r.stats.DroppedPayloadBytes += uint64(covered)
	switch reason {
	case ErrFragmentTimeout:
		r.stats.TimedOutMessages++
	case ErrQueueOverflow:
		r.stats.OverflowDropped++
	case ErrConnectionClosed:
		r.stats.CloseDropped++
	}
	r.h.OnDrop(DropInfo{
		MessageID: id,
		TotalLen:  total,
		Covered:   covered,
		Reason:    reason,
		At:        now,
	})
}

func (r *Reassembler) rejectFrameLocked(hdr FrameHeader, reason error, now time.Time) {
	r.stats.RejectedFragments++
	r.h.OnDrop(DropInfo{
		MessageID: hdr.MessageID,
		TotalLen:  hdr.TotalLen,
		Reason:    reason,
		At:        now,
	})
}

func (r *Reassembler) noteRejectedFrameLocked() {
	r.stats.RejectedFragments++
}

func (r *Reassembler) sweepLocked(now time.Time) {
	r.nextSweep = now.Add(r.cfg.SweepInterval)
	for len(r.order) > 0 {
		pm := r.order[0]
		if pm.deadline.After(now) {
			break
		}
		if r.cur != nil && r.cur.pm == pm {
			r.cur.pm = nil
			r.cur.duplicate = false
		}
		r.dropPendingLocked(pm, ErrFragmentTimeout, now)
	}
}

func (r *Reassembler) releaseAllLocked(reason error) {
	now := r.cfg.Clock()
	r.cur = nil
	r.headerFill = 0
	for r.pendingCount > 0 {
		pm := r.oldestLocked(nil)
		if pm == nil {
			break
		}
		r.dropPendingLocked(pm, reason, now)
	}
	r.pending = make(map[uint64]*pendingMessage, 16)
	r.order = r.order[:0]
	r.pendingBytes = 0
	r.pendingBytesPayload = 0
	r.pendingCount = 0
}

func (r *Reassembler) failLocked(err error) {
	if r.broken == nil {
		r.broken = err
		if errors.Is(err, ErrBadHeader) {
			r.stats.ParseErrors++
		}
	}
	r.releaseAllLocked(err)
}

func (r *Reassembler) updateWatermarksLocked() {
	if r.pendingBytes > r.highBytes {
		r.highBytes = r.pendingBytes
	}
	if r.pendingCount > r.highMessages {
		r.highMessages = r.pendingCount
	}
}
