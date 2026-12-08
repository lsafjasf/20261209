package fragreasm

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestRandomFragmentPermutations(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 8 << 10
	cfg.MaxFragmentSize = 128
	cfg.MaxFragmentsPerMessage = 4096

	for iteration := 0; iteration < 300; iteration++ {
		size := rng.Intn(4096)
		payload := make([]byte, size)
		for i := range payload {
			payload[i] = byte(rng.Intn(256))
		}
		frag := 1 + rng.Intn(128)
		base := uint64(iteration + 1)
		frames, err := FragmentMessage(base, payload, frag)
		if err != nil {
			t.Fatalf("iteration %d FragmentMessage: %v", iteration, err)
		}
		rng.Shuffle(len(frames), func(i, j int) { frames[i], frames[j] = frames[j], frames[i] })
		stream := appendAll(nil, frames)

		c := &collector{}
		r := newTestReassembler(t, cfg, c)
		pos := 0
		for pos < len(stream) {
			n := 1 + rng.Intn(97)
			if pos+n > len(stream) {
				n = len(stream) - pos
			}
			if err := r.Feed(stream[pos : pos+n]); err != nil {
				t.Fatalf("iteration %d Feed: %v", iteration, err)
			}
			pos += n
		}
		assertMessages(t, c.messages(), []messageSpec{{id: base, payload: payload, frag: frag}})
		if stats := r.Stats(); stats.PendingBytes != 0 || stats.DroppedMessages != 0 {
			t.Fatalf("iteration %d left state: %+v", iteration, stats)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRandomInterleavedMessages(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 4 << 10
	cfg.MaxFragmentSize = 128
	cfg.MaxFragmentsPerMessage = 4096

	for iteration := 0; iteration < 60; iteration++ {
		specs := make([]messageSpec, 6)
		var all [][]byte
		for i := range specs {
			size := rng.Intn(600)
			payload := bytes.Repeat([]byte{byte('a' + i)}, size)
			frag := 1 + rng.Intn(64)
			specs[i] = messageSpec{id: uint64(iteration*10 + i), payload: payload, frag: frag}
			frames, err := FragmentMessage(specs[i].id, payload, frag)
			if err != nil {
				t.Fatalf("FragmentMessage: %v", err)
			}
			all = append(all, frames...)
		}
		rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
		stream := appendAll(nil, all)

		c := &collector{}
		r := newTestReassembler(t, cfg, c)
		pos := 0
		for pos < len(stream) {
			n := 1 + rng.Intn(211)
			if pos+n > len(stream) {
				n = len(stream) - pos
			}
			if err := r.Feed(stream[pos : pos+n]); err != nil {
				t.Fatalf("iteration %d Feed: %v", iteration, err)
			}
			pos += n
		}
		got := c.messages()
		if len(got) != len(specs) {
			t.Fatalf("iteration %d got %d messages, want %d", iteration, len(got), len(specs))
		}
		byID := make(map[uint64][]byte, len(got))
		for _, m := range got {
			byID[m.ID] = m.Data
		}
		for _, spec := range specs {
			if !bytes.Equal(byID[spec.id], spec.payload) {
				t.Fatalf("iteration %d message %d mismatch", iteration, spec.id)
			}
		}
		if stats := r.Stats(); stats.PendingBytes != 0 || stats.DroppedMessages != 0 {
			t.Fatalf("iteration %d left state: %+v", iteration, stats)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
