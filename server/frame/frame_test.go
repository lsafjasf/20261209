package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestWriteAndReadRoundTrip(t *testing.T) {
	payload := []byte("hello framegate")
	var buf bytes.Buffer
	if err := Write(&buf, payload); err != nil {
		t.Fatalf("Write: %v", err)
	}

	n, err := ReadHeader(&buf, MaxPayload)
	if err != nil {
		t.Fatalf("ReadHeader: %v", err)
	}
	if int(n) != len(payload) {
		t.Fatalf("header length = %d, want %d", n, len(payload))
	}
	body := make([]byte, n)
	if err := ReadBody(&buf, body); err != nil {
		t.Fatalf("ReadBody: %v", err)
	}
	if !bytes.Equal(body, payload) {
		t.Fatalf("body = %q, want %q", body, payload)
	}
}

func TestReadHeaderValidation(t *testing.T) {
	t.Run("empty frame", func(t *testing.T) {
		_, err := ReadHeader(bytes.NewReader(make([]byte, 4)), MaxPayload)
		if !errors.Is(err, ErrEmptyFrame) {
			t.Fatalf("err = %v, want ErrEmptyFrame", err)
		}
	})
	t.Run("oversized frame", func(t *testing.T) {
		var header [4]byte
		header[0] = 1
		_, err := ReadHeader(bytes.NewReader(header[:]), 16)
		if !errors.Is(err, ErrOversizedFrame) {
			t.Fatalf("err = %v, want ErrOversizedFrame", err)
		}
	})
	t.Run("truncated header", func(t *testing.T) {
		_, err := ReadHeader(bytes.NewReader([]byte{0, 1}), MaxPayload)
		if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			t.Fatalf("err = %v, want EOF-class error", err)
		}
	})
}

func TestReadBodyPartialIsError(t *testing.T) {
	// Header claims 8 bytes but only 3 arrive: the caller must see an error
	// and never treat the partial buffer as a complete frame.
	err := ReadBody(bytes.NewReader([]byte{1, 2, 3}), make([]byte, 8))
	if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		t.Fatalf("err = %v, want unexpected EOF", err)
	}
}

func TestPoolReusesSizeClasses(t *testing.T) {
	pool := NewPool(64 * 1024)
	buf := pool.Get(100)
	if cap(buf) < 100 || len(buf) != 100 {
		t.Fatalf("buffer len=%d cap=%d", len(buf), cap(buf))
	}
	pool.Put(buf)

	again := pool.Get(100)
	if cap(again) != cap(buf) {
		t.Fatalf("expected same size class, cap=%d vs %d", cap(again), cap(buf))
	}
	pool.Put(again)

	// A foreign buffer is dropped instead of being retained.
	foreign := make([]byte, 333)
	pool.Put(foreign)
}
