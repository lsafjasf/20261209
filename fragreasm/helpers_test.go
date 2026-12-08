package fragreasm

import (
	"bytes"
	"sync"
	"testing"
)

type collector struct {
	mu    sync.Mutex
	msgs  []Message
	drops []DropInfo
}

func (c *collector) OnMessage(m Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.msgs = append(c.msgs, m)
	return nil
}

func (c *collector) OnDrop(d DropInfo) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drops = append(c.drops, d)
}

func (c *collector) messages() []Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Message(nil), c.msgs...)
}

func (c *collector) dropEvents() []DropInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]DropInfo(nil), c.drops...)
}

type messageSpec struct {
	id      uint64
	payload []byte
	frag    int
}

func framesFor(t testing.TB, spec messageSpec) [][]byte {
	t.Helper()
	frames, err := FragmentMessage(spec.id, spec.payload, spec.frag)
	if err != nil {
		t.Fatalf("FragmentMessage: %v", err)
	}
	return frames
}

func appendAll(dst []byte, frames [][]byte) []byte {
	for _, f := range frames {
		dst = append(dst, f...)
	}
	return dst
}

func interleavedStream(t testing.TB, specs []messageSpec) []byte {
	t.Helper()
	grouped := make([][][]byte, len(specs))
	maxFrames := 0
	for i, spec := range specs {
		grouped[i] = framesFor(t, spec)
		if len(grouped[i]) > maxFrames {
			maxFrames = len(grouped[i])
		}
	}
	var stream []byte
	for round := 0; round < maxFrames; round++ {
		for i := range grouped {
			if round < len(grouped[i]) {
				stream = append(stream, grouped[i][round]...)
			}
		}
	}
	return stream
}

func feedChunks(t testing.TB, r *Reassembler, stream []byte, sizes ...int) {
	t.Helper()
	pos, si := 0, 0
	for pos < len(stream) {
		size := sizes[si%len(sizes)]
		if size < 1 {
			t.Fatal("chunk size must be positive")
		}
		end := pos + size
		if end > len(stream) {
			end = len(stream)
		}
		if err := r.Feed(stream[pos:end]); err != nil {
			t.Fatalf("Feed at byte %d: %v", pos, err)
		}
		pos = end
		si++
	}
}

func newTestReassembler(t testing.TB, cfg Config, h Handler) *Reassembler {
	t.Helper()
	r, err := New(cfg, h)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

func assertMessages(t testing.TB, got []Message, want []messageSpec) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d messages, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].ID != want[i].id {
			t.Fatalf("message %d id = %d, want %d", i, got[i].ID, want[i].id)
		}
		if !bytes.Equal(got[i].Data, want[i].payload) {
			t.Fatalf("message %d payload mismatch: got %d bytes, want %d",
				i, len(got[i].Data), len(want[i].payload))
		}
	}
}

func assertNoMessages(t testing.TB, c *collector) {
	t.Helper()
	if n := len(c.messages()); n != 0 {
		t.Fatalf("got %d complete messages, want none", n)
	}
}
