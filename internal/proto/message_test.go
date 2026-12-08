package proto

import (
	"bytes"
	"errors"
	"testing"
)

func TestMessageRoundTrip(t *testing.T) {
	inner := &Message{Type: MsgPing, Elements: []Element{
		{Tag: TagText, Value: []byte("leaf")},
	}}
	msg := &Message{Type: MsgGroup, Elements: []Element{
		{Tag: TagBytes, Value: []byte{1, 2, 3}},
		{Tag: TagGroup, Sub: inner},
	}}
	body, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := DecodeMessage(body)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if decoded.Type != MsgGroup || len(decoded.Elements) != 2 {
		t.Fatalf("decoded shape wrong: %+v", decoded)
	}
	group := decoded.Elements[1]
	if group.Sub == nil || len(group.Sub.Elements) != 1 ||
		!bytes.Equal(group.Sub.Elements[0].Value, []byte("leaf")) {
		t.Fatalf("nested element wrong: %+v", group)
	}
}

func nestedMessage(depth int) *Message {
	m := &Message{Type: MsgPing}
	for i := 0; i < depth; i++ {
		m = &Message{Type: MsgGroup, Elements: []Element{{Tag: TagGroup, Sub: m}}}
	}
	return m
}

func TestDepthLimit(t *testing.T) {
	if _, err := EncodeMessage(nestedMessage(MaxDepth + 1)); !errors.Is(err, ErrDepth) {
		t.Fatalf("encode: want ErrDepth, got %v", err)
	}

	// A hand-crafted wire payload nesting past the cap must be rejected
	// regardless of the encoder's own guard.
	raw := encodeRawGroups(MaxDepth + 10)
	if _, err := DecodeMessage(raw); !errors.Is(err, ErrDepth) {
		t.Fatalf("decode: want ErrDepth, got %v", err)
	}

	// Exactly at the cap is accepted.
	ok, err := EncodeMessage(nestedMessage(MaxDepth))
	if err != nil {
		t.Fatalf("encode at cap: %v", err)
	}
	if _, err := DecodeMessage(ok); err != nil {
		t.Fatalf("decode at cap: %v", err)
	}
}

func TestTruncatedMessage(t *testing.T) {
	body, err := EncodeMessage(&Message{Type: MsgEcho, Elements: []Element{
		{Tag: TagText, Value: []byte("hello")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	cuts := []int{0, 1, 2, 3, 4, len(body) - 1}
	for _, n := range cuts {
		if _, err := DecodeMessage(body[:n]); !errors.Is(err, ErrTruncated) {
			t.Fatalf("cut=%d: want ErrTruncated, got %v", n, err)
		}
	}
}

func TestTrailingBytesRejected(t *testing.T) {
	body, err := EncodeMessage(&Message{Type: MsgPing})
	if err != nil {
		t.Fatal(err)
	}
	body = append(body, 0xAA)
	if _, err := DecodeMessage(body); !errors.Is(err, ErrMalformed) {
		t.Fatalf("want ErrMalformed for trailing bytes, got %v", err)
	}
}

func TestDeclaredValueBeyondBody(t *testing.T) {
	// Header promises a 100-byte value but the body ends immediately.
	body := []byte{MsgPing, 0, 1, TagText, 0, 0, 0, 100}
	if _, err := DecodeMessage(body); !errors.Is(err, ErrTruncated) {
		t.Fatalf("want ErrTruncated, got %v", err)
	}
}

func TestUnknownTypeAndTag(t *testing.T) {
	if _, err := DecodeMessage([]byte{99, 0, 0}); !errors.Is(err, ErrMalformed) {
		t.Fatalf("type: want malformed, got %v", err)
	}
	body := []byte{MsgPing, 0, 1, 77, 0, 0, 0, 0}
	if _, err := DecodeMessage(body); !errors.Is(err, ErrMalformed) {
		t.Fatalf("tag: want malformed, got %v", err)
	}
}

func TestGroupLengthMismatch(t *testing.T) {
	// Group TLV declares 10 bytes but holds a valid 3-byte message only.
	body := []byte{
		MsgGroup, 0, 1,
		TagGroup, 0, 0, 0, 10,
		MsgPing, 0, 0,
	}
	if _, err := DecodeMessage(body); !errors.Is(err, ErrMalformed) {
		t.Fatalf("want ErrMalformed for group length mismatch, got %v", err)
	}
}

func TestElementCountCapped(t *testing.T) {
	// Declare MaxElements+1 entries but supply none: must fail on the cap
	// before any per-element work.
	body := []byte{MsgPing, uint16Hi(MaxElements + 1), uint16Lo(MaxElements + 1)}
	if _, err := DecodeMessage(body); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
}

func encodeRawGroups(depth int) []byte {
	inner := []byte{MsgPing, 0, 0}
	for i := 0; i < depth; i++ {
		g := []byte{MsgGroup, 0, 1, TagGroup,
			byte(len(inner) >> 24), byte(len(inner) >> 16),
			byte(len(inner) >> 8), byte(len(inner))}
		inner = append(g, inner...)
	}
	return inner
}

func uint16Hi(v int) uint8 { return uint8(v >> 8) }
func uint16Lo(v int) uint8 { return uint8(v) }
