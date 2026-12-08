package main

import (
	"flag"
	"fmt"
	"math"
	"net"
	"runtime"
	"sort"
	"sync"
	"time"

	"framegate/server/frame"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9000", "server address")
	conns := flag.Int("conns", 1000, "number of concurrent connections")
	requests := flag.Int("requests", 100, "echo requests per connection")
	payload := flag.Int("payload", 256, "payload bytes per request")
	mode := flag.String("mode", "echo", "echo | halfframe | hold")
	holdFor := flag.Duration("hold", 5*time.Second, "duration to keep hold-mode connections open")
	flag.Parse()

	switch *mode {
	case "echo":
		runEcho(*addr, *conns, *requests, *payload)
	case "halfframe":
		runHalfFrame(*addr, *conns)
	case "hold":
		runHold(*addr, *conns, *holdFor)
	default:
		panic("unknown mode: " + *mode)
	}
}

func dial(addr string) net.Conn {
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		panic(err)
	}
	return conn
}

func runEcho(addr string, nConns, nRequests, payloadSize int) {
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		latency []time.Duration
		failed  int
	)
	start := time.Now()
	for i := 0; i < nConns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn := dial(addr)
			defer conn.Close()
			payload := make([]byte, payloadSize)
			for j := range payload {
				payload[j] = byte(j)
			}
			buf := make([]byte, payloadSize)
			for r := 0; r < nRequests; r++ {
				reqStart := time.Now()
				if err := frame.Write(conn, payload); err != nil {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				length, err := frame.ReadHeader(conn, uint32(payloadSize)+1)
				if err != nil || int(length) != payloadSize {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				if err := frame.ReadBody(conn, buf); err != nil {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				mu.Lock()
				latency = append(latency, time.Since(reqStart))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })

	total := nConns * nRequests
	fmt.Printf("echo: conns=%d requests=%d failed=%d duration=%s rps=%.0f\n",
		nConns, total, failed, elapsed.Round(time.Millisecond),
		float64(len(latency))/elapsed.Seconds())
	if len(latency) > 0 {
		fmt.Printf("latency: p50=%s p95=%s p99=%s max=%s\n",
			percentile(latency, 0.50), percentile(latency, 0.95),
			percentile(latency, 0.99), latency[len(latency)-1])
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	return sorted[idx]
}

// runHalfFrame opens connections that send only a length prefix (or a prefix
// plus part of the body) and then stall. The server must not process them as
// requests and must reclaim everything once the clients disconnect.
func runHalfFrame(addr string, nConns int) {
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < nConns; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn := dial(addr)
			defer conn.Close()
			var header [4]byte
			header[3] = 64 // claims a 64-byte body
			if i%2 == 0 {
				_, _ = conn.Write(header[:]) // header only, no body
			} else {
				_, _ = conn.Write(header[:])
				_, _ = conn.Write(make([]byte, 32)) // half the body, then stall
			}
			time.Sleep(200 * time.Millisecond)
		}(i)
	}
	wg.Wait()
	fmt.Printf("halfframe: %d partial connections closed after %s\n",
		nConns, time.Since(start).Round(time.Millisecond))
}

// runHold opens idle connections and keeps them open for the test duration,
// used to verify the 10k connection budget and memory ceiling.
func runHold(addr string, nConns int, holdFor time.Duration) {
	var wg sync.WaitGroup
	start := time.Now()
	conns := make([]net.Conn, 0, nConns)
	var mu sync.Mutex
	for i := 0; i < nConns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn := dial(addr)
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		}()
	}
	wg.Wait()
	memStats := runtimeMemStats()
	fmt.Printf("hold: %d idle connections established in %s, server-visible rss check is external\n",
		len(conns), time.Since(start).Round(time.Millisecond))
	fmt.Printf("client-side heap alloc=%d MiB sys=%d MiB\n",
		memStats.alloc/1024/1024, memStats.sys/1024/1024)
	time.Sleep(holdFor)
	for _, conn := range conns {
		_ = conn.Close()
	}
}

type memSnapshot struct{ alloc, sys uint64 }

func runtimeMemStats() memSnapshot {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return memSnapshot{alloc: ms.Alloc, sys: ms.Sys}
}
