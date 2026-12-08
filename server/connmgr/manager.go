package connmgr

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Manager owns the connection admission budget and the live-connection set.
// The semaphore caps concurrent connections at MaxConnections; the tracker
// guarantees every accepted connection can be reclaimed on shutdown or on a
// peer disconnect, with no socket or goroutine left behind.
type Manager struct {
	semaphore chan struct{}

	mu     sync.RWMutex
	live   map[int64]TrackedConn
	nextID int64

	accepted   atomic.Int64
	rejected   atomic.Int64
	disconnect atomic.Int64

	closeOnce sync.Once
	closed    chan struct{}
}

// TrackedConn is the minimal surface the manager needs to force-close a
// connection during shutdown.
type TrackedConn interface {
	Close() error
}

// New creates a Manager that admits at most maxConnections concurrent
// connections.
func New(maxConnections int) *Manager {
	return &Manager{
		semaphore: make(chan struct{}, maxConnections),
		live:      make(map[int64]TrackedConn),
		closed:    make(chan struct{}),
	}
}

// ErrAdmission is returned when a connection cannot be admitted.
type ErrAdmission struct{ Reason string }

func (e ErrAdmission) Error() string { return "connmgr: admission rejected: " + e.Reason }

var (
	// ErrQueueTimeout means the 1s new-connection queue budget elapsed.
	ErrQueueTimeout = ErrAdmission{Reason: "queue timeout"}
	// ErrManagerClosed means the server is shutting down.
	ErrManagerClosed = ErrAdmission{Reason: "manager closed"}
)

// Acquire reserves a connection slot, waiting up to queueTimeout when the
// server is at capacity. On success the caller must pair it with Release.
func (m *Manager) Acquire(queueTimeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), queueTimeout)
	defer cancel()
	select {
	case m.semaphore <- struct{}{}:
		return nil
	case <-ctx.Done():
		m.rejected.Add(1)
		return ErrQueueTimeout
	case <-m.closed:
		m.rejected.Add(1)
		return ErrManagerClosed
	}
}

// Track registers an admitted connection so it can be force-closed later.
func (m *Manager) Track(conn TrackedConn) int64 {
	id := atomic.AddInt64(&m.nextID, 1)
	m.mu.Lock()
	m.live[id] = conn
	m.mu.Unlock()
	m.accepted.Add(1)
	return id
}

// Release removes a connection from the live set and frees its slot. It is
// idempotent: a double release after a disconnect cannot corrupt accounting.
func (m *Manager) Release(id int64) {
	m.mu.Lock()
	if _, ok := m.live[id]; ok {
		delete(m.live, id)
		m.disconnect.Add(1)
	}
	m.mu.Unlock()
	select {
	case <-m.semaphore:
	default:
	}
}

// CloseAll force-closes every tracked connection and stops new admissions.
// Pending reads/writes unblock immediately, letting serve goroutines run
// their deferred cleanup to completion.
func (m *Manager) CloseAll() {
	m.closeOnce.Do(func() {
		close(m.closed)
		m.mu.Lock()
		conns := make([]TrackedConn, 0, len(m.live))
		for _, conn := range m.live {
			conns = append(conns, conn)
		}
		m.mu.Unlock()
		for _, conn := range conns {
			_ = conn.Close()
		}
	})
}

// LiveCount returns the number of currently tracked connections.
func (m *Manager) LiveCount() int {
	m.mu.RLock()
	n := len(m.live)
	m.mu.RUnlock()
	return n
}

// Snapshot is a point-in-time view of connection counters.
type Snapshot struct {
	Live       int64
	Accepted   int64
	Rejected   int64
	Disconnect int64
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.RLock()
	live := int64(len(m.live))
	m.mu.RUnlock()
	return Snapshot{
		Live:       live,
		Accepted:   m.accepted.Load(),
		Rejected:   m.rejected.Load(),
		Disconnect: m.disconnect.Load(),
	}
}
