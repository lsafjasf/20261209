package proto

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	payload := []byte("hello binsafe")
	var buf bytes.Buffer
	if err := WriteFrame(&buf, 0, payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	got, flags, err := ReadFrame(&buf, nil)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if flags != 0 || !bytes.Equal(got, payload) {
		t.Fatalf("round trip mismatch: %q flags=%d", got, flags)
	}
}

func TestEmptyBodyFrame(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, FlagForTest(), nil); err != nil {
		t.Fatal(err)
	}
	body, _, err := ReadFrame(&buf, nil)
	if err != nil || len(body) != 0 {
		t.Fatalf("empty body: body=%v err=%v", body, err)
	}
}

func TestTruncatedHeaderAndBody(t *testing.T) {
	full := func() []byte {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, 0, []byte("0123456789")); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}()

	cases := map[string][]byte{
		"header": full[:4],
		"body":   full[:HeaderSize+3],
		"crc":    full[:len(full)-2],
	}
	for name, cut := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := ReadFrame(bytes.NewReader(cut), nil)
			if !errors.Is(err, ErrTruncated) {
				t.Fatalf("want ErrTruncated, got %v", err)
			}
		})
	}

	// A completely idle stream is a clean EOF, not an error.
	if _, _, err := ReadFrame(bytes.NewReader(nil), nil); !errors.Is(err, io.EOF) {
		t.Fatalf("want io.EOF, got %v", err)
	}
}

func TestHugeLengthRejectedBeforeAlloc(t *testing.T) {
	allocated := 0
	alloc := &Allocator{
		Alloc: func(size int) ([]byte, error) {
			allocated += size
			return make([]byte, size), nil
		},
		Free: func([]byte) {},
	}
	header := make([]byte, HeaderSize)
	copy(header[0:4], Magic)
	header[4] = Version
	put := func(v uint32) {
		header[6] = byte(v >> 24)
		header[7] = byte(v >> 16)
		header[8] = byte(v >> 8)
		header[9] = byte(v)
	}
	put(MaxFramePayload + 1)
	_, _, err := ReadFrame(bytes.NewReader(header), alloc)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
	if allocated != 0 {
		t.Fatalf("allocator charged %d bytes for a rejected length", allocated)
	}
}

func TestBadMagicAndCRC(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, 0, []byte("xyz")); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 'X'
	if _, _, err := ReadFrame(bytes.NewReader(badMagic), nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("magic: want malformed, got %v", err)
	}

	badCRC := append([]byte(nil), raw...)
	badCRC[len(badCRC)-1] ^= 0x01
	if _, _, err := ReadFrame(bytes.NewReader(badCRC), nil); !errors.Is(err, ErrMalformed) {
		t.Fatalf("crc: want malformed, got %v", err)
	}
}

func TestWriteRejectsOversize(t *testing.T) {
	if err := WriteFrame(io.Discard, 0, make([]byte, MaxFramePayload+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
}

// FlagForTest keeps the test file free of server-package constants.
func FlagForTest() uint8 { return 0 }
