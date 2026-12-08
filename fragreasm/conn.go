package fragreasm

import (
	"errors"
	"io"
	"net"
	"time"
)

// DefaultReadBufferSize keeps the socket read buffer well inside the one
// megabyte per-connection budget alongside the reassembly pool.
const DefaultReadBufferSize = 32 << 10

// ServeConn reads conn until EOF or an error, feeding every byte to a fresh
// per-connection Reassembler. Read deadlines are used only to invoke Sweep
// while the connection is idle. The reassembler is always closed before
// ServeConn returns, releasing all partial fragments even when the peer
// disconnects mid-message.
func ServeConn(conn net.Conn, cfg Config, h Handler) error {
	if conn == nil {
		return errors.New("fragreasm: nil connection")
	}
	normalized, err := cfg.normalized()
	if err != nil {
		return err
	}
	r, err := New(normalized, h)
	if err != nil {
		return err
	}
	defer r.Close()

	buf := make([]byte, DefaultReadBufferSize)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(normalized.SweepInterval))
		n, readErr := conn.Read(buf)
		if n > 0 {
			if feedErr := r.Feed(buf[:n]); feedErr != nil {
				return feedErr
			}
		}
		if readErr != nil {
			var netErr net.Error
			if errors.As(readErr, &netErr) && netErr.Timeout() {
				r.Sweep()
				continue
			}
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			return readErr
		}
	}
}
