package server

import (
	"errors"
	"sync"
)

// ErrBudgetExhausted means the global frame-buffer budget is fully charged.
// Callers treat it as a back-pressure signal, not a crash.
var ErrBudgetExhausted = errors.New("server: frame memory budget exhausted")

// frameBudget is a weighted counting semaphore over bytes. Acquire either
// gets the full requested amount or nothing, so a hostile huge length can
// never overshoot the ceiling through partial accounting.
type frameBudget struct {
	mu      sync.Mutex
	cond    *sync.Cond
	limit   int
	current int
}

func newFrameBudget(limit int) *frameBudget {
	b := &frameBudget{limit: limit}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// tryAcquire reserves size bytes. It never blocks, so a malformed-input
// flood cannot wedge an accept/handler goroutine on the budget lock.
func (b *frameBudget) tryAcquire(size int) bool {
	if size < 0 || size > b.limit {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.current+size > b.limit {
		return false
	}
	b.current += size
	return true
}

func (b *frameBudget) release(size int) {
	b.mu.Lock()
	b.current -= size
	if b.current < 0 {
		b.current = 0
	}
	b.cond.Broadcast()
	b.mu.Unlock()
}

func (b *frameBudget) inUse() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.current
}

// ipCounter tracks live connections per remote IP, enforcing fair admission
// so one source cannot occupy every server slot.
type ipCounter struct {
	mu    sync.Mutex
	perIP map[string]int
}

func newIPCounter() *ipCounter {
	return &ipCounter{perIP: make(map[string]int)}
}

func (c *ipCounter) admit(ip string, max int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.perIP[ip] >= max {
		return false
	}
	c.perIP[ip]++
	return true
}

func (c *ipCounter) release(ip string) {
	c.mu.Lock()
	if c.perIP[ip] > 0 {
		c.perIP[ip]--
		if c.perIP[ip] == 0 {
			delete(c.perIP, ip)
		}
	}
	c.mu.Unlock()
}
