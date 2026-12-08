package proto

import "errors"

// Protocol errors are sentinel values so callers can map a malformed input
// onto a stable error code instead of panicking or hanging.
var (
	// ErrTruncated means the stream ended before a declared-length region was
	// fully received (torn frame, half-closed connection, short body).
	ErrTruncated = errors.New("proto: truncated input")
	// ErrFrameTooLarge means a declared length exceeds the hard cap. The
	// offending bytes are never allocated.
	ErrFrameTooLarge = errors.New("proto: frame exceeds size limit")
	// ErrDepth means nesting exceeded MaxDepth. Parsing stops immediately.
	ErrDepth = errors.New("proto: nesting too deep")
	// ErrMalformed covers bad magic, unknown type, bad CRC, trailing bytes and
	// any other structural violation.
	ErrMalformed = errors.New("proto: malformed message")
)

// ProtocolError annotates a sentinel with a human-readable detail while
// preserving errors.Is matching against the sentinel above.
type ProtocolError struct {
	Op  string
	Err error
}

func (e *ProtocolError) Error() string {
	if e.Op == "" {
		return e.Err.Error()
	}
	return "proto: " + e.Op + ": " + e.Err.Error()
}

func (e *ProtocolError) Unwrap() error { return e.Err }

func wrap(op string, err error) error {
	return &ProtocolError{Op: op, Err: err}
}
