package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"

	"example.com/fragreasm/fragreasm"
)

type handler struct {
	start time.Time
	lat   []time.Duration
	count int
	drops int
}

func (h *handler) OnMessage(m fragreasm.Message) error {
	h.lat = append(h.lat, time.Since(h.start))
	h.count++
	if len(m.Data) != 48 {
		return fmt.Errorf("message %d has %d bytes, want 48", m.ID, len(m.Data))
	}
	want := byte(m.ID)
	if m.Data[0] != want || m.Data[len(m.Data)-1] != want {
		return fmt.Errorf("message %d payload is inconsistent", m.ID)
	}
	return nil
}

func (h *handler) OnDrop(fragreasm.DropInfo) { h.drops++ }

func buildStream(count, frag int) []byte {
	payload := make([]byte, 48)
	stream := make([]byte, 0, count*(3*fragreasm.HeaderSize+48))
	for id := 0; id < count; id++ {
		for i := range payload {
			payload[i] = byte(id)
		}
		frames, err := fragreasm.FragmentMessage(uint64(id), payload, frag)
		if err != nil {
			panic(err)
		}
		for _, frame := range frames {
			stream = append(stream, frame...)
		}
	}
	return stream
}

func main() {
	count := flag.Int("count", 100000, "number of logical messages")
	frag := flag.Int("frag", 16, "maximum bytes per fragment")
	chunk := flag.Int("chunk", 4096, "network read size in bytes")
	slo := flag.Duration("slo", 50*time.Millisecond, "tail latency limit")
	flag.Parse()

	if *count < 1 || *frag < 1 || *chunk < 1 {
		fmt.Fprintln(os.Stderr, "count, frag, and chunk must be positive")
		os.Exit(2)
	}
	runtime.GC()
	stream := buildStream(*count, *frag)
	h := &handler{lat: make([]time.Duration, 0, *count)}
	r, err := fragreasm.New(fragreasm.DefaultConfig(), h)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer r.Close()

	started := time.Now()
	for pos := 0; pos < len(stream); {
		end := pos + *chunk
		if end > len(stream) {
			end = len(stream)
		}
		h.start = time.Now()
		if err := r.Feed(stream[pos:end]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		pos = end
	}
	elapsed := time.Since(started)
	stats := r.Stats()
	if h.count != *count {
		fmt.Fprintf(os.Stderr, "delivered %d messages, want %d\n", h.count, *count)
		os.Exit(1)
	}
	if h.drops != 0 {
		fmt.Fprintf(os.Stderr, "dropped %d messages under normal load\n", h.drops)
		os.Exit(1)
	}

	lat := append([]time.Duration(nil), h.lat...)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p50 := lat[len(lat)*50/100]
	p99 := lat[len(lat)*99/100]
	p999 := lat[len(lat)*999/1000]
	maxLat := lat[len(lat)-1]
	throughput := float64(len(stream)) / elapsed.Seconds() / (1 << 20)

	fmt.Printf("messages=%d stream_bytes=%d throughput=%.1fMB/s\n", h.count, len(stream), throughput)
	fmt.Printf("latency p50=%s p99=%s p99.9=%s max=%s\n", p50, p99, p999, maxLat)
	fmt.Printf("pending_bytes_high_water=%d pending_messages_high_water=%d pending_now=%d\n",
		stats.HighWaterPendingBytes, stats.HighWaterPendingMsgs, stats.PendingBytes)

	status := "PASS"
	if p999 > *slo || maxLat > *slo {
		status = "FAIL"
	}
	fmt.Printf("tail_slo=%s status=%s\n", *slo, status)
	if status == "FAIL" {
		os.Exit(1)
	}
}
