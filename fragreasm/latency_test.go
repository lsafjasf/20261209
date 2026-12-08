package fragreasm

import (
	"bytes"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"
)

type latencyCollector struct {
	start time.Time
	lat   []time.Duration
	count int
	drops int
}

func (l *latencyCollector) OnMessage(m Message) error {
	l.lat = append(l.lat, time.Since(l.start))
	l.count++
	last := byte(m.ID)
	if len(m.Data) != 48 || m.Data[0] != last || m.Data[47] != last {
		return fmt.Errorf("message %d has wrong shape", m.ID)
	}
	return nil
}

func (l *latencyCollector) OnDrop(DropInfo) { l.drops++ }

func buildLatencyStream(count int) []byte {
	payload := make([]byte, 48)
	stream := make([]byte, 0, count*(3*HeaderSize+48))
	for id := 0; id < count; id++ {
		for i := range payload {
			payload[i] = byte(id)
		}
		frames, _ := FragmentMessage(uint64(id), payload, 16)
		for _, frame := range frames {
			stream = append(stream, frame...)
		}
	}
	return stream
}

func TestTailLatency100k(t *testing.T) {
	runtime.GC()
	const count = 100000
	stream := buildLatencyStream(count)
	cfg := DefaultConfig()
	h := &latencyCollector{lat: make([]time.Duration, 0, count)}
	r := newTestReassembler(t, cfg, h)
	defer r.Close()

	const chunk = 4096
	for pos := 0; pos < len(stream); {
		end := pos + chunk
		if end > len(stream) {
			end = len(stream)
		}
		h.start = time.Now()
		if err := r.Feed(stream[pos:end]); err != nil {
			t.Fatalf("Feed at %d: %v", pos, err)
		}
		pos = end
	}
	if h.count != count {
		t.Fatalf("delivered %d messages, want %d", h.count, count)
	}
	if h.drops != 0 {
		t.Fatalf("dropped %d messages under normal load", h.drops)
	}
	stats := r.Stats()
	if stats.PendingMessages != 0 || stats.PendingBytes != 0 {
		t.Fatalf("pending state after complete stream: %+v", stats)
	}

	lat := append([]time.Duration(nil), h.lat...)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p50 := lat[len(lat)*50/100]
	p99 := lat[len(lat)*99/100]
	p999 := lat[len(lat)*999/1000]
	maxLat := lat[len(lat)-1]
	t.Logf("100k messages: p50=%s p99=%s p99.9=%s max=%s highWaterBytes=%d",
		p50, p99, p999, maxLat, stats.HighWaterPendingBytes)
	if p999 > 50*time.Millisecond || maxLat > 50*time.Millisecond {
		t.Fatalf("tail latency exceeds 50ms: p99.9=%s max=%s", p999, maxLat)
	}
}

func TestDefaultMemoryBound(t *testing.T) {
	cfg := DefaultConfig()
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for id := uint64(0); id < 200; id++ {
		frame, err := EncodeFrame(id, 64<<10, 0, bytes.Repeat([]byte{byte(id)}, 1<<10))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Feed(frame); err != nil {
			t.Fatalf("Feed %d: %v", id, err)
		}
		stats := r.Stats()
		if stats.PendingBytes > HardMemoryLimit {
			t.Fatalf("per-connection memory %d exceeds 1 MiB", stats.PendingBytes)
		}
	}
	stats := r.Stats()
	if stats.HighWaterPendingBytes > cfg.MaxPendingBytes {
		t.Fatalf("high water %d exceeds configured budget %d",
			stats.HighWaterPendingBytes, cfg.MaxPendingBytes)
	}
	if stats.HighWaterPendingBytes > HardMemoryLimit {
		t.Fatalf("high water %d exceeds 1 MiB", stats.HighWaterPendingBytes)
	}
	if stats.OverflowDropped == 0 {
		t.Fatal("expected pressure evictions")
	}
	assertNoMessages(t, c)
}

func Benchmark100kFragmentedMessages(b *testing.B) {
	const count = 100000
	stream := buildLatencyStream(count)
	cfg := DefaultConfig()
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h := &latencyCollector{}
		r, err := New(cfg, h)
		if err != nil {
			b.Fatal(err)
		}
		for pos := 0; pos < len(stream); pos += 4096 {
			end := pos + 4096
			if end > len(stream) {
				end = len(stream)
			}
			if err := r.Feed(stream[pos:end]); err != nil {
				b.Fatal(err)
			}
		}
		if h.count != count {
			b.Fatalf("delivered %d, want %d", h.count, count)
		}
		r.Close()
	}
}
