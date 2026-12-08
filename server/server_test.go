package server

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"framegate/server/frame"
)

func newTestServer(t *testing.T, mutate func(*Config)) *Server {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.IdleTimeout = 500 * time.Millisecond
	cfg.QueueTimeout = 200 * time.Millisecond
	if mutate != nil {
		mutate(&cfg)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ln, err := srv.Bind()
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return srv
}

func dialTest(t *testing.T, srv *Server) net.Conn {
	t.Helper()
	addr := srv.Addr().String()
	if addr == "" {
		waitUntil(t, func() bool { return srv.Addr() != nil }, "listener registered")
		addr = srv.Addr().String()
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestEchoRoundTrip(t *testing.T) {
	srv := newTestServer(t, nil)
	conn := dialTest(t, srv)

	payload := bytes.Repeat([]byte("ab"), 64)
	if err := frame.Write(conn, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	length, err := frame.ReadHeader(conn, frame.MaxPayload)
	if err != nil {
		t.Fatalf("read response header: %v", err)
	}
	if int(length) != len(payload) {
		t.Fatalf("response length = %d, want %d", length, len(payload))
	}
	buf := make([]byte, length)
	if err := frame.ReadBody(conn, buf); err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if !bytes.Equal(buf, payload) {
		t.Fatal("echo payload mismatch")
	}

	snap := srv.Snapshot()
	if snap.RequestsCompleted != 1 {
		t.Fatalf("requests completed = %d, want 1", snap.RequestsCompleted)
	}
}

// HalfFrame tests must never be dispatched: a truncated body is counted as
// incomplete and the connection is closed without a response.
func TestHalfFrameIsNotProcessed(t *testing.T) {
	var handled int
	srv := newTestServer(t, func(c *Config) {
		c.Handler = HandlerFunc(func(_ context.Context, p []byte) ([]byte, error) {
			handled++
			return p, nil
		})
	})

	t.Run("header only", func(t *testing.T) {
		conn := dialTest(t, srv)
		var header [4]byte
		header[3] = 64 // claims 64 bytes, none sent
		if _, err := conn.Write(header[:]); err != nil {
			t.Fatalf("write header: %v", err)
		}
		_ = conn.(*net.TCPConn).CloseWrite() // signal EOF without a local RST
		assertServerCloses(t, conn)
	})

	t.Run("partial body", func(t *testing.T) {
		conn := dialTest(t, srv)
		var header [4]byte
		header[3] = 64
		if _, err := conn.Write(header[:]); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := conn.Write(make([]byte, 32)); err != nil {
			t.Fatalf("write half body: %v", err)
		}
		_ = conn.(*net.TCPConn).CloseWrite() // half body, then clean EOF
		assertServerCloses(t, conn)
	})

	if handled != 0 {
		t.Fatalf("handler invoked %d times for incomplete frames", handled)
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == 0 },
		"half-frame connections are reclaimed")
}

func assertServerCloses(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	one := make([]byte, 1)
	n, err := conn.Read(one)
	if n != 0 || err == nil {
		t.Fatalf("expected EOF after half frame, got n=%d err=%v", n, err)
	}
}

func TestOversizedAndEmptyFramesRejected(t *testing.T) {
	srv := newTestServer(t, nil)

	conn := dialTest(t, srv)
	var big [4]byte
	big[0] = 0x01
	big[3] = 0x00 // 16 MiB claim, far above MaxPayload
	if _, err := conn.Write(big[:]); err != nil {
		t.Fatalf("write oversized header: %v", err)
	}
	assertServerCloses(t, conn)

	conn = dialTest(t, srv)
	if _, err := conn.Write(make([]byte, 4)); err != nil {
		t.Fatalf("write empty header: %v", err)
	}
	assertServerCloses(t, conn)

	snap := srv.Snapshot()
	if snap.ProtocolViolations < 2 {
		t.Fatalf("protocol violations = %d, want >= 2", snap.ProtocolViolations)
	}
}

// A slow trickling client must be cut off by the idle deadline and cannot
// hold its connection slot forever.
func TestIdleTimeoutReclaimsTricklingClient(t *testing.T) {
	srv := newTestServer(t, nil)
	before := srv.Snapshot().Connections.Accepted

	conn := dialTest(t, srv)
	var header [4]byte
	header[3] = 64
	if _, err := conn.Write(header[:]); err != nil {
		t.Fatalf("write header: %v", err)
	}
	// Go quiet immediately; the per-frame idle deadline must fire.
	assertServerCloses(t, conn)

	snap := srv.Snapshot()
	if snap.IdleTimeouts == 0 {
		t.Fatalf("idle timeouts = 0, want >= 1")
	}
	if got := snap.Connections.Accepted - before; got != 1 {
		t.Fatalf("accepted delta = %d, want 1", got)
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == 0 },
		"active connections return to zero")
}

// When the server is at capacity, new connections queue for QueueTimeout and
// are then rejected with an immediate close instead of being half-admitted.
func TestAdmissionQueueTimeout(t *testing.T) {
	srv := newTestServer(t, func(c *Config) {
		c.MaxConnections = 2
		c.QueueTimeout = 250 * time.Millisecond
	})

	holders := make([]net.Conn, 2)
	for i := range holders {
		holders[i] = dialTest(t, srv)
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == 2 },
		"capacity is saturated")

	queued, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial queued: %v", err)
	}
	_ = queued.SetReadDeadline(time.Now().Add(2 * time.Second))
	one := make([]byte, 1)
	n, err := queued.Read(one)
	if n != 0 || err == nil {
		t.Fatalf("queued conn should be closed after timeout, got n=%d err=%v", n, err)
	}

	// Freeing a slot admits the next connection within the queue window.
	_ = holders[0].Close()
	next := dialTest(t, srv)
	waitUntil(t, func() bool {
		snap := srv.Snapshot()
		return snap.ActiveConnections == 2
	}, "freed slot is reused")
	_ = next

	if r := srv.Snapshot().Connections.Rejected; r < 1 {
		t.Fatalf("rejected = %d, want >= 1", r)
	}
}

func TestDisconnectReclaimsAllResources(t *testing.T) {
	srv := newTestServer(t, nil)

	const n = 50
	conns := make([]net.Conn, n)
	for i := range conns {
		conns[i] = dialTest(t, srv)
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == n },
		"all connections tracked")

	for _, conn := range conns {
		_ = conn.Close()
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == 0 },
		"active connections drain after disconnect")

	snap := srv.Snapshot()
	if snap.Connections.Live != 0 {
		t.Fatalf("live connections = %d, want 0", snap.Connections.Live)
	}
	if snap.Connections.Disconnect < int64(n) {
		t.Fatalf("disconnects = %d, want >= %d", snap.Connections.Disconnect, n)
	}

	// Shutdown must complete even with repeated disconnect churn.
	runtime.GC()
}

func TestShutdownClosesIdleConnections(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Addr = "127.0.0.1:0"
	cfg.IdleTimeout = time.Minute
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ln, err := srv.Bind()
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	waitUntil(t, func() bool { return srv.Snapshot().ActiveConnections == 1 },
		"connection is active")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	one := make([]byte, 1)
	if n, err := conn.Read(one); n != 0 || err == nil {
		t.Fatalf("expected EOF after shutdown, n=%d err=%v", n, err)
	}
	_ = conn.Close()
	if live := srv.Snapshot().Connections.Live; live != 0 {
		t.Fatalf("live after shutdown = %d, want 0", live)
	}
}

func TestConfigBudgetValidation(t *testing.T) {
	base := DefaultConfig()

	cfg := base
	cfg.MaxPayload = PerConnectionBudget
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "256 KiB") {
		t.Fatalf("per-connection budget not enforced, got %v", err)
	}

	cfg = base
	cfg.MaxConnections = TotalMemoryBudget/cfg.PerConnectionWorstCase() + 1
	if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), "1 GiB") {
		t.Fatalf("total memory budget not enforced, got %v", err)
	}

	if worst := base.PerConnectionWorstCase(); worst > PerConnectionBudget {
		t.Fatalf("default worst case %d exceeds per-connection budget", worst)
	}
	if uint64(base.MaxConnections)*uint64(base.PerConnectionWorstCase()) > TotalMemoryBudget {
		t.Fatal("default config exceeds total memory budget")
	}
}

func waitUntil(t *testing.T, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}
