package server

import (
	"net"
	"time"
)

// deadlineReader enforces two bounds on every frame read:
//
//   - an absolute total deadline (a huge body cannot take forever),
//   - a per-Read idle deadline (a silent peer is dropped quickly instead of
//     occupying a connection slot until the total deadline elapses).

type deadlineReader struct {
	conn         net.Conn
	total        time.Time
	idleInterval time.Duration
}

func (d *deadlineReader) Read(p []byte) (n int, err error) {
	next := time.Now().Add(d.idleInterval)
	if next.After(d.total) {
		next = d.total
	}
	if err = d.conn.SetReadDeadline(next); err != nil {
		return 0, err
	}
	return d.conn.Read(p)
}
