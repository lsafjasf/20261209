package fragreasm

import (
	"bytes"
	"errors"
	"testing"
)

func TestStickyFramesInOneRead(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 4096
	cfg.MaxMessageSize = 4096
	specs := []messageSpec{
		{id: 1, payload: []byte("one"), frag: 4096},
		{id: 2, payload: []byte("two"), frag: 4096},
		{id: 3, payload: bytes.Repeat([]byte("x"), 300), frag: 4096},
	}
	stream := interleavedStream(t, specs)
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	if err := r.Feed(stream); err != nil {
		t.Fatalf("Feed: %v", err)
	}
	assertMessages(t, c.messages(), specs)
	stats := r.Stats()
	if stats.Messages != uint64(len(specs)) {
		t.Fatalf("Messages = %d, want %d", stats.Messages, len(specs))
	}
	if stats.PendingMessages != 0 || stats.PendingBytes != 0 {
		t.Fatalf("pending state leaked: %+v", stats)
	}
}

func TestEveryByteFeed(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 25
	cfg.MaxMessageSize = 200
	payload := bytes.Repeat([]byte("abcdef"), 30)
	spec := messageSpec{id: 77, payload: payload, frag: 25}
	stream := appendAll(nil, framesFor(t, spec))
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for i := range stream {
		if err := r.Feed(stream[i : i+1]); err != nil {
			t.Fatalf("Feed byte %d: %v", i, err)
		}
	}
	assertMessages(t, c.messages(), []messageSpec{spec})
}

func TestFragmentedAndCoalescedInterleaved(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 64
	specs := make([]messageSpec, 24)
	for i := range specs {
		payload := bytes.Repeat([]byte{byte('A' + i)}, 90+i)
		specs[i] = messageSpec{id: uint64(1000 + i), payload: payload, frag: 32}
	}
	stream := interleavedStream(t, specs)
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	feedChunks(t, r, stream, 1, 7, 13, 29, 61, 257)
	got := c.messages()
	if len(got) != len(specs) {
		t.Fatalf("got %d messages, want %d", len(got), len(specs))
	}
	byID := make(map[uint64][]byte, len(got))
	for _, m := range got {
		if _, exists := byID[m.ID]; exists {
			t.Fatalf("duplicate delivery for message %d", m.ID)
		}
		byID[m.ID] = m.Data
	}
	for _, spec := range specs {
		if !bytes.Equal(byID[spec.id], spec.payload) {
			t.Fatalf("message %d payload mismatch", spec.id)
		}
	}
}

func TestOutOfOrderFragments(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 16
	payload := bytes.Repeat([]byte("0123456789"), 20) // 200 bytes
	frames := framesFor(t, messageSpec{id: 9, payload: payload, frag: 16})
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for i := len(frames) - 1; i >= 0; i-- {
		if err := r.Feed(frames[i]); err != nil {
			t.Fatalf("Feed frame %d: %v", i, err)
		}
	}
	assertMessages(t, c.messages(), []messageSpec{{id: 9, payload: payload, frag: 16}})
}

func TestDuplicateFragmentIsIdempotent(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 16
	payload := bytes.Repeat([]byte("dup"), 40)
	frames := framesFor(t, messageSpec{id: 5, payload: payload, frag: 16})
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for _, frame := range frames {
		if err := r.Feed(frame); err != nil {
			t.Fatalf("Feed: %v", err)
		}
		if err := r.Feed(frame); err != nil {
			t.Fatalf("duplicate Feed: %v", err)
		}
	}
	assertMessages(t, c.messages(), []messageSpec{{id: 5, payload: payload, frag: 16}})
	if n := len(c.dropEvents()); n != 0 {
		t.Fatalf("duplicate fragments produced %d drops", n)
	}
}

func TestPartialMessageIsNeverDelivered(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 32
	payload := bytes.Repeat([]byte("partial"), 31) // 217 bytes
	frames := framesFor(t, messageSpec{id: 12, payload: payload, frag: 32})
	stream := appendAll(nil, frames[:len(frames)-1])
	c := &collector{}
	r := newTestReassembler(t, cfg, c)

	if err := r.Feed(stream); err != nil {
		t.Fatalf("Feed: %v", err)
	}
	assertNoMessages(t, c)
	if stats := r.Stats(); stats.PendingMessages != 1 {
		t.Fatalf("PendingMessages = %d, want 1", stats.PendingMessages)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	stats := r.Stats()
	if stats.PendingMessages != 0 || stats.PendingBytes != 0 {
		t.Fatalf("Close did not release pending state: %+v", stats)
	}
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrConnectionClosed) {
		t.Fatalf("drop events = %+v, want one connection-closed drop", drops)
	}
	if err := r.Feed(stream); !errors.Is(err, ErrClosed) {
		t.Fatalf("Feed after Close = %v, want ErrClosed", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestConflictingOverlapDropsWholeMessage(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 64
	cfg.MaxFragmentSize = 64
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	total := uint32(32)
	f1, err := EncodeFrame(20, total, 0, bytes.Repeat([]byte("a"), 20))
	if err != nil {
		t.Fatal(err)
	}
	f2, err := EncodeFrame(20, total, 12, bytes.Repeat([]byte("b"), 12))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(f1); err != nil {
		t.Fatalf("Feed f1: %v", err)
	}
	if err := r.Feed(f2); err != nil {
		t.Fatalf("Feed f2 should drop only the message: %v", err)
	}
	assertNoMessages(t, c)
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrConflictingFragment) {
		t.Fatalf("drops = %+v, want conflicting fragment", drops)
	}

	good := messageSpec{id: 21, payload: []byte("still works"), frag: 4}
	if err := r.Feed(appendAll(nil, framesFor(t, good))); err != nil {
		t.Fatalf("Feed good message: %v", err)
	}
	assertMessages(t, c.messages(), []messageSpec{good})
}

func TestZeroLengthMessage(t *testing.T) {
	cfg := DefaultConfig()
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	frame, err := EncodeFrame(1, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(frame); err != nil {
		t.Fatalf("Feed: %v", err)
	}
	assertMessages(t, c.messages(), []messageSpec{{id: 1, payload: []byte{}, frag: 1}})
}
