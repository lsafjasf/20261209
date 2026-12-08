package server

import (
	"runtime"
	"testing"
	"time"
)

func TestNoGoroutineLeakAfterAttack(t *testing.T) {
	srv := testServer(t, nil)
	base := runtime.NumGoroutine()

	// Open and abandon many connections that each send a truncated frame.
	for i := 0; i < 40; i++ {
		conn := dial(t, srv)
		header := make([]byte, 10)
		copy(header[0:4], "BISF")
		header[4] = 1
		header[9] = 200 // declares a 200-byte body that never arrives
		if _, err := conn.Write(header); err != nil {
			t.Fatal(err)
		}
		// Do not close: the server must reclaim everything on its deadlines.
	}

	// Wait well past the test limits (header 500ms, idle 200ms, frame 2s).
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if srv.Snapshot().ActiveConnections == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if active := srv.Snapshot().ActiveConnections; active != 0 {
		t.Fatalf("active connections = %d, want 0 after deadlines", active)
	}

	// Give goroutine teardown a moment, then compare against the baseline.
	time.Sleep(200 * time.Millisecond)
	runtime.GC()
	if got := runtime.NumGoroutine(); got > base+2 {
		t.Fatalf("goroutines grew from %d to %d (leak)", base, got)
	}
	if used := srv.Snapshot().FrameBytesInUse; used != 0 {
		t.Fatalf("frame budget in use = %d, want 0", used)
	}
}
