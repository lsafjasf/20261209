package frame

import (
	"encoding/binary"
	"errors"
	"io"
)

// HeaderSize is the fixed 4-byte big-endian length prefix.
const HeaderSize = 4

// MaxPayload is the default upper bound for one request payload (64 KiB).
// It stays well below the 256 KiB per-connection memory budget so that the
// worst-case buffering of a single connection never exceeds that budget.
const MaxPayload = 64 * 1024

var (
	// ErrEmptyFrame is returned when the length prefix is zero.
	ErrEmptyFrame = errors.New("frame: empty payload is not a valid request")
	// ErrOversizedFrame is returned when the length prefix exceeds the limit.
	ErrOversizedFrame = errors.New("frame: payload length exceeds configured limit")
)

// ReadHeader reads exactly the 4-byte length prefix and validates it against
// the configured maximum payload. A zero or oversized length is a protocol
// error; the caller must close the connection without reading a body.
func ReadHeader(r io.Reader, maxPayload uint32) (uint32, error) {
	var header [HeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, err
	}
	n := binary.BigEndian.Uint32(header[:])
	if n == 0 {
		return 0, ErrEmptyFrame
	}
	if n > maxPayload {
		return 0, ErrOversizedFrame
	}
	return n, nil
}

// ReadBody reads exactly len(buf) bytes. A partial frame surfaces io.EOF or
// io.ErrUnexpectedEOF and the partially filled buffer must never be treated
// as a complete request.
func ReadBody(r io.Reader, buf []byte) error {
	_, err := io.ReadFull(r, buf)
	return err
}

// Write sends a single length-prefixed frame. It is used for both requests
// and responses; short writes are retried internally by io.Writer contract.
func Write(w io.Writer, payload []byte) error {
	var header [HeaderSize]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(payload) == 0 {
		return nil
	}
	_, err := w.Write(payload)
	return err
}
