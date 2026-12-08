package frame

import "sync"

// Pool reuses payload buffers so that 10k concurrent connections do not keep
// 10k permanently allocated frame buffers in steady state. Buffers are split
// into power-of-two size classes to avoid wasting capacity on small frames.
type Pool struct {
	classes []sync.Pool
	sizes   []int
}

// NewPool builds size classes from 1 KiB up to maxPayload (inclusive, rounded
// up to the next power of two).
func NewPool(maxPayload int) *Pool {
	var sizes []int
	for size := 1024; ; size <<= 1 {
		sizes = append(sizes, size)
		if size >= maxPayload {
			break
		}
	}
	p := &Pool{sizes: sizes}
	p.classes = make([]sync.Pool, len(sizes))
	for i := range sizes {
		size := sizes[i]
		p.classes[i].New = func() any {
			buf := make([]byte, size)
			return &buf
		}
	}
	return p
}

func (p *Pool) classIndex(n int) int {
	for i, size := range p.sizes {
		if n <= size {
			return i
		}
	}
	return len(p.sizes) - 1
}

// Get returns a buffer with capacity >= n. The returned slice is truncated to
// exactly n so callers can ReadFull into it directly.
func (p *Pool) Get(n int) []byte {
	idx := p.classIndex(n)
	buf := p.classes[idx].Get().(*[]byte)
	return (*buf)[:n]
}

// Put returns a buffer to its size class. Buffers that do not match any class
// are dropped so the pool cannot retain arbitrarily large allocations.
func (p *Pool) Put(buf []byte) {
	capacity := cap(buf)
	for i, size := range p.sizes {
		if capacity == size {
			rebased := buf[:capacity]
			p.classes[i].Put(&rebased)
			return
		}
	}
}
