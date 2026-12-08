package server

import (
	"net"
	"runtime"
	"testing"
	"time"
)

// TestNoGoroutineLeakOnDisconnect opens and closes many connections through
// half frames and clean disconnects, then asserts the goroutine population
// returns to its baseline: a leaked serve goroutine would retain the socket,
// the buffers and the per-connection deadline state.
func TestNoGoroutineLeakOnDisconnect(t *testing.T) {
	srv := newTestServer(t, nil)

	// Settle the runtime (background timers, accept loop) before baselining.
	time.Sleep(50 * time.Millisecond)
	runtime.GC()
	baseline := srv.Goroutines()

	const rounds = 5
	const perRound = 100
	for round := 0; round < rounds; round++ {
		conns := make([]net.Conn, perRound)
		for i := range conns {
			conns[i] = dialTest(t, srv)
		}
		waitUntil(t, func() bool {
			return srv.Snapshot().ActiveConnections == perRound
		}, "round connections are tracked")

		for i, conn := range conns {
			if i%3 == 0 {
				var header [4]byte
				header[3] = 16
				_, _ = conn.Write(header[:]) // half frame, then disconnect
			}
			_ = conn.Close()
		}
		waitUntil(t, func() bool {
			return srv.Snapshot().ActiveConnections == 0
		}, "round connections are reclaimed")
	}

	// Give the runtime a moment to shrink stacks after the goroutines exit.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if srv.Goroutines() <= baseline+2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: baseline=%d now=%d", baseline, srv.Goroutines())
}
