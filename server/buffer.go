package server

import (
	"bufio"
	"net"
)

// Bounded buffered I/O keeps per-connection kernel-side copies small while
// still coalescing writes. The buffer sizes are part of the per-connection
// memory budget validated in Config.validate.

func newBufioReader(conn net.Conn, size int) *bufio.Reader {
	return bufio.NewReaderSize(conn, size)
}

func newBufioWriter(conn net.Conn, size int) *bufio.Writer {
	return bufio.NewWriterSize(conn, size)
}
