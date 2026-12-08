package server

import "time"

// Limits is the complete resource policy for one server. Every value is a
// hard bound enforced before untrusted bytes can turn into work or memory.
type Limits struct {
	// MaxConnections bounds simultaneous TCP connections, so accept can never
	// spawn an unbounded number of goroutines.
	MaxConnections int
	// MaxConnectionsPerIP stops one client from filling every connection slot
	// and starving other clients.
	MaxConnectionsPerIP int
	// FrameBudgetBytes is the global ceiling for frame payload buffers across
	// all connections. Stays well under the 256 MiB process budget.
	FrameBudgetBytes int
	// MaxFramesPerConn bounds the number of requests on one connection.
	MaxFramesPerConn int

	// HeaderTimeout covers reading the fixed 10-byte frame header.
	HeaderTimeout time.Duration
	// IdleReadTimeout bounds the gap between two consecutive reads while a
	// frame is streaming in. A silent peer is dropped quickly instead of
	// occupying a slot until the full-frame deadline.
	IdleReadTimeout time.Duration
	// FrameTimeout covers one full frame (body + checksum).
	FrameTimeout time.Duration
	// IdleTimeout is the maximum silence between two frames.
	IdleTimeout time.Duration
	// WriteTimeout bounds every write, so a stuck peer cannot hold resources.
	WriteTimeout time.Duration
	// ShutdownTimeout bounds graceful draining on SIGINT/SIGTERM.
	ShutdownTimeout time.Duration
}

// DefaultLimits returns the production policy: ~64 MiB of frame buffers plus
// bounded goroutine/stack overhead, comfortably below 256 MiB RSS.
func DefaultLimits() Limits {
	return Limits{
		MaxConnections: 64,
		// Per-IP cap is a small fraction of total slots so a single source
		// can never starve other clients (or co-located healthy traffic).
		MaxConnectionsPerIP: 4,
		FrameBudgetBytes:    64 << 20,
		MaxFramesPerConn:    100_000,
		HeaderTimeout:       2 * time.Second,
		IdleReadTimeout:     2 * time.Second,
		FrameTimeout:        10 * time.Second,
		IdleTimeout:         15 * time.Second,
		WriteTimeout:        5 * time.Second,
		ShutdownTimeout:     10 * time.Second,
	}
}
