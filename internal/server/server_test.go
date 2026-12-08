package server

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"binsafe/internal/proto"
)

func testServer(t *testing.T, mutate func(*Limits)) *Server {
	t.Helper()
	limits := DefaultLimits()
	limits.MaxConnections = 4
	limits.MaxConnectionsPerIP = 32
	limits.FrameBudgetBytes = 1 << 20 // 1 MiB
	limits.HeaderTimeout = 500 * time.Millisecond
	limits.IdleReadTimeout = 200 * time.Millisecond
	limits.FrameTimeout = 2 * time.Second
	limits.WriteTimeout = time.Second
	if mutate != nil {
		mutate(&limits)
	}
	srv := New(limits)
	ln, err := srv.Bind("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Shutdown() })
	return srv
}

func dial(t *testing.T, srv *Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", srv.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func validPingFrame(t *testing.T) []byte {
	t.Helper()
	body, err := proto.EncodeMessage(&proto.Message{
		Type:     proto.MsgPing,
		Elements: []proto.Element{{Tag: proto.TagText, Value: []byte("hi")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return frame(t, body)
}

func frame(t *testing.T, body []byte) []byte {
	t.Helper()
	header := make([]byte, proto.HeaderSize)
	copy(header[0:4], proto.Magic)
	header[4] = proto.Version
	binary.BigEndian.PutUint32(header[6:10], uint32(len(body)))
	h := crc32.NewIEEE()
	h.Write(header)
	h.Write(body)
	out := append(header, body...)
	var trailer [4]byte
	binary.BigEndian.PutUint32(trailer[:], h.Sum32())
	return append(out, trailer[:]...)
}

func TestValidRequestServed(t *testing.T) {
	srv := testServer(t, nil)
	conn := dial(t, srv)
	if _, err := conn.Write(validPingFrame(t)); err != nil {
		t.Fatal(err)
	}
	body, flags, err := proto.ReadFrame(conn, nil)
	if err != nil {
		t.Fatal(err)
	}
	if flags != FlagOK {
		t.Fatalf("flags = %d, want FlagOK", flags)
	}
	msg, err := proto.DecodeMessage(body)
	if err != nil || msg.Type != proto.MsgPing {
		t.Fatalf("bad response: %+v err=%v", msg, err)
	}
}

func TestTruncatedFrameClosesCleanly(t *testing.T) {
	srv := testServer(t, nil)
	conn := dial(t, srv)
	header := make([]byte, proto.HeaderSize)
	copy(header[0:4], proto.Magic)
	header[4] = proto.Version
	binary.BigEndian.PutUint32(header[6:10], 500)
	if _, err := conn.Write(header); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	conn.(*net.TCPConn).CloseWrite()

	// Server sends an error frame then closes; either outcome is acceptable,
	// but it must happen fast and without panicking the process.
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.Copy(io.Discard, conn); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("drain: %v", err)
	}
	if got := srv.Snapshot().PanicsRecovered; got != 0 {
		t.Fatalf("panics = %d, want 0", got)
	}
}

func TestSilentConnectionDroppedByDeadline(t *testing.T) {
	srv := testServer(t, nil)
	conn := dial(t, srv)
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 16)
	if _, err := conn.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("silent conn should be closed, got %v", err)
	}
}

func TestSlowTrickleDroppedFast(t *testing.T) {
	srv := testServer(t, nil)
	conn := dial(t, srv)
	header := make([]byte, proto.HeaderSize)
	copy(header[0:4], proto.Magic)
	header[4] = proto.Version
	binary.BigEndian.PutUint32(header[6:10], 4)
	start := time.Now()
	go func() {
		for _, b := range header {
			_, _ = conn.Write([]byte{b})
			time.Sleep(150 * time.Millisecond)
		}
	}()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	io.Copy(io.Discard, conn)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("trickle survived %v, should be cut near the idle deadline", elapsed)
	}
}

func TestHugeLengthDoesNotConsumeBudget(t *testing.T) {
	srv := testServer(t, nil)
	conn := dial(t, srv)
	header := make([]byte, proto.HeaderSize)
	copy(header[0:4], proto.Magic)
	header[4] = proto.Version
	binary.BigEndian.PutUint32(header[6:10], 1<<31)
	if _, err := conn.Write(header); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	io.Copy(io.Discard, conn)

	if got := srv.Snapshot().FrameBytesInUse; got != 0 {
		t.Fatalf("budget in use = %d, want 0 after rejected length", got)
	}
}

func TestConnectionLimitProtectsHealthyClients(t *testing.T) {
	srv := testServer(t, nil)

	// Occupy every slot with slow trickle attackers that stay alive (each
	// byte resets the idle deadline, while the total frame deadline bounds
	// how long they can linger).
	var occupied []net.Conn
	for i := 0; i < 4; i++ {
		conn := dial(t, srv)
		occupied = append(occupied, conn)
		go func(c net.Conn) {
			ticker := time.NewTicker(80 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if _, err := c.Write([]byte{0x00}); err != nil {
						return
					}
				case <-time.After(3 * time.Second):
					return
				}
			}
		}(conn)
	}
	time.Sleep(100 * time.Millisecond)

	// Every slot is held; the next connection must be refused at accept time.
	conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
	if err != nil {
		t.Fatalf("dial should complete (refuse happens after accept): %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.Copy(io.Discard, conn); err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("drain refused conn: %v", err)
	}
	conn.Close()
	if got := srv.Snapshot().RejectedAdmission; got == 0 {
		t.Fatal("over-limit connection was not counted as rejected")
	}

	// Once attackers hit their idle deadline and vacate, healthy traffic flows.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if _, err := conn.Write(validPingFrame(t)); err != nil {
			conn.Close()
			continue
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := proto.ReadFrame(conn, nil); err == nil {
			conn.Close()
			return
		}
		conn.Close()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("healthy client never got served after attackers drained")
}

func TestConcurrentAttackDoesNotStarveOrCrash(t *testing.T) {
	srv := testServer(t, nil)
	var wg sync.WaitGroup

	// Attackers: truncated frames, garbage and silence, all from many goroutines.
	for a := 0; a < 12; a++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
				if err != nil {
					continue
				}
				switch seed % 3 {
				case 0:
					header := make([]byte, proto.HeaderSize)
					copy(header[0:4], proto.Magic)
					binary.BigEndian.PutUint32(header[6:10], 9999)
					_, _ = conn.Write(header)
				case 1:
					_, _ = conn.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x00})
				case 2:
					// silent: rely on the idle deadline
				}
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				_, _ = io.Copy(io.Discard, conn)
				conn.Close()
			}
		}(a)
	}

	// Healthy client must keep getting served throughout the attack.
	okFrames := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			conn, err := net.DialTimeout("tcp", srv.Addr().String(), time.Second)
			if err != nil {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if _, err := conn.Write(validPingFrame(t)); err == nil {
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				if _, _, rerr := proto.ReadFrame(conn, nil); rerr == nil {
					okFrames++
				}
			}
			conn.Close()
			time.Sleep(25 * time.Millisecond)
		}
	}()
	wg.Wait()

	if okFrames < 10 {
		t.Fatalf("healthy client only got %d responses during attack", okFrames)
	}
	st := srv.Snapshot()
	if st.PanicsRecovered != 0 {
		t.Fatalf("panics = %d, want 0", st.PanicsRecovered)
	}
	if st.FrameBytesInUse != 0 {
		t.Fatalf("leaked budget bytes = %d", st.FrameBytesInUse)
	}
}
