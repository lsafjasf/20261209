package fragreasm

import (
	"bytes"
	"errors"
	"testing"
)

func rawFrame(h FrameHeader, payload []byte) []byte {
	hdr := make([]byte, HeaderSize)
	writeHeader(hdr, h)
	return append(hdr, payload...)
}

func TestHeaderSplitAtEveryOffset(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 32
	cfg.MaxMessageSize = 128
	payload := bytes.Repeat([]byte("split"), 15) // 75 bytes
	spec := messageSpec{id: 99, payload: payload, frag: 32}
	stream := appendAll(nil, framesFor(t, spec))

	for split := 0; split <= len(stream); split++ {
		c := &collector{}
		r := newTestReassembler(t, cfg, c)
		if err := r.Feed(stream[:split]); err != nil {
			t.Fatalf("split %d first Feed: %v", split, err)
		}
		if err := r.Feed(stream[split:]); err != nil {
			t.Fatalf("split %d second Feed: %v", split, err)
		}
		assertMessages(t, c.messages(), []messageSpec{spec})
		if stats := r.Stats(); stats.PendingMessages != 0 || stats.PendingBytes != 0 {
			t.Fatalf("split %d leaked pending state: %+v", split, stats)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("split %d Close: %v", split, err)
		}
	}
}

func TestInvalidFragmentGeometryIsDropped(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 64
	cfg.MaxFragmentSize = 64
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	cases := []struct {
		name string
		hdr  FrameHeader
		body []byte
	}{
		{
			name: "missing flags",
			hdr:  FrameHeader{MessageID: 1, TotalLen: 32, FragmentOffset: 0, FragmentLen: 16},
			body: bytes.Repeat([]byte("a"), 16),
		},
		{
			name: "end past total",
			hdr:  FrameHeader{Flags: FlagFirst, MessageID: 2, TotalLen: 32, FragmentOffset: 20, FragmentLen: 20},
			body: bytes.Repeat([]byte("b"), 20),
		},
		{
			name: "empty middle fragment",
			hdr:  FrameHeader{Flags: 0, MessageID: 3, TotalLen: 32, FragmentOffset: 16, FragmentLen: 0},
			body: nil,
		},
	}
	for _, tc := range cases {
		if err := r.Feed(rawFrame(tc.hdr, tc.body)); err != nil {
			t.Fatalf("%s: Feed should only drop the message: %v", tc.name, err)
		}
	}
	if n := len(c.messages()); n != 0 {
		t.Fatalf("invalid geometry delivered %d messages", n)
	}
	drops := c.dropEvents()
	if len(drops) != len(cases) {
		t.Fatalf("drops = %d, want %d", len(drops), len(cases))
	}
	for _, d := range drops {
		if !errors.Is(d.Reason, ErrInvalidFragment) {
			t.Fatalf("drop reason = %v, want ErrInvalidFragment", d.Reason)
		}
	}
	good := messageSpec{id: 4, payload: []byte("valid after garbage"), frag: 16}
	if err := r.Feed(appendAll(nil, framesFor(t, good))); err != nil {
		t.Fatal(err)
	}
	assertMessages(t, c.messages(), []messageSpec{good})
}

func TestMessageIDReuseWithDifferentTotalDropsBoth(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 64
	cfg.MaxFragmentSize = 32
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	first, err := EncodeFrame(7, 32, 0, bytes.Repeat([]byte("a"), 16))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(first); err != nil {
		t.Fatal(err)
	}
	second, err := EncodeFrame(7, 48, 16, bytes.Repeat([]byte("b"), 16))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(second); err != nil {
		t.Fatalf("conflict should not kill stream: %v", err)
	}
	assertNoMessages(t, c)
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrConflictingFragment) {
		t.Fatalf("drops = %+v, want one conflict", drops)
	}
	good := messageSpec{id: 8, payload: []byte("new id"), frag: 4}
	if err := r.Feed(appendAll(nil, framesFor(t, good))); err != nil {
		t.Fatal(err)
	}
	assertMessages(t, c.messages(), []messageSpec{good})
}

func TestFragmentCountCapDropsPartial(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 64
	cfg.MaxFragmentSize = 8
	cfg.MaxFragmentsPerMessage = 2
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	payload := bytes.Repeat([]byte("f"), 64)
	frames := framesFor(t, messageSpec{id: 1, payload: payload, frag: 8})
	for _, frame := range frames {
		if err := r.Feed(frame); err != nil {
			t.Fatal(err)
		}
	}
	assertNoMessages(t, c)
	drops := c.dropEvents()
	if len(drops) == 0 || !errors.Is(drops[0].Reason, ErrTooManyFragments) {
		t.Fatalf("drops = %+v, want too-many-fragments", drops)
	}
	good := messageSpec{id: 2, payload: []byte("bounded"), frag: 8}
	if err := r.Feed(appendAll(nil, framesFor(t, good))); err != nil {
		t.Fatal(err)
	}
	assertMessages(t, c.messages(), []messageSpec{good})
}

func TestUnknownVersionIsFatal(t *testing.T) {
	c := &collector{}
	r := newTestReassembler(t, DefaultConfig(), c)
	defer r.Close()

	frame, err := EncodeFrame(1, 4, 0, []byte("abcd"))
	if err != nil {
		t.Fatal(err)
	}
	frame[4] = 9
	if err := r.Feed(frame); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("Feed = %v, want ErrBadHeader", err)
	}
	assertNoMessages(t, c)
}

func TestEncoderRejectsEmptyNonzeroFragment(t *testing.T) {
	if _, err := EncodeFrame(1, 10, 5, nil); !errors.Is(err, ErrInvalidFragment) {
		t.Fatalf("EncodeFrame = %v, want ErrInvalidFragment", err)
	}
	if _, err := FragmentMessage(1, []byte("abc"), 0); err == nil {
		t.Fatal("FragmentMessage accepted zero maxFragment")
	}
}
