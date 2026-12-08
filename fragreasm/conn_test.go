package fragreasm

import (
	"bytes"
	"errors"
	"net"
	"testing"
	"time"
)

func runServeConn(t *testing.T, cfg Config, c *collector, stream []byte, closeAfter bool) (<-chan error, func()) {
	t.Helper()
	client, server := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- ServeConn(server, cfg, c)
	}()
	go func() {
		_, _ = client.Write(stream)
		if closeAfter {
			_ = client.Close()
		}
	}()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	stop := func() {
		_ = client.Close()
		_ = server.Close()
	}
	return done, stop
}

func TestServeConnDeliversFragmentedMessage(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 32
	payload := bytes.Repeat([]byte("serve"), 50)
	spec := messageSpec{id: 42, payload: payload, frag: 32}
	stream := appendAll(nil, framesFor(t, spec))
	c := &collector{}

	done, _ := runServeConn(t, cfg, c, stream, true)
	if err := <-done; err != nil {
		t.Fatalf("ServeConn: %v", err)
	}
	assertMessages(t, c.messages(), []messageSpec{spec})
}

func TestServeConnReleasesOnPeerClose(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 32
	payload := bytes.Repeat([]byte("peer"), 40)
	frames := framesFor(t, messageSpec{id: 43, payload: payload, frag: 32})
	stream := appendAll(nil, frames[:len(frames)-1])
	c := &collector{}

	done, _ := runServeConn(t, cfg, c, stream, true)
	if err := <-done; err != nil {
		t.Fatalf("ServeConn: %v", err)
	}
	assertNoMessages(t, c)
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrConnectionClosed) {
		t.Fatalf("drops = %+v, want one close-time release", drops)
	}
}

func TestServeConnSweepsIdleFragment(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FragmentTimeout = 100 * time.Millisecond
	cfg.SweepInterval = 20 * time.Millisecond
	cfg.MaxMessageSize = 128
	cfg.MaxFragmentSize = 64
	frame, err := EncodeFrame(44, 128, 0, bytes.Repeat([]byte("idle"), 16))
	if err != nil {
		t.Fatal(err)
	}
	c := &collector{}
	done, stop := runServeConn(t, cfg, c, frame, false)

	deadline := time.Now().Add(250 * time.Millisecond)
	for time.Now().Before(deadline) {
		if len(c.dropEvents()) > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrFragmentTimeout) {
		t.Fatalf("drops = %+v, want one idle timeout release", drops)
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatalf("ServeConn after idle timeout: %v", err)
	}
}
