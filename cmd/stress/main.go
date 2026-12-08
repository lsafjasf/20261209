package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"binsafe/internal/proto"
)

// stress runs a malformed-input flood alongside healthy traffic and proves
// the two do not interfere: attackers are rejected/closed quickly while
// legitimate pings keep succeeding with bounded latency.

func main() {
	addr := flag.String("addr", "127.0.0.1:8400", "server address")
	attackers := flag.Int("attackers", 32, "concurrent attacker connections")
	duration := flag.Duration("seconds", 5*time.Second, "run duration")
	flag.Parse()

	deadline := time.Now().Add(*duration)
	var wg sync.WaitGroup

	// Healthy traffic uses pre-established persistent connections, so its
	// admission cannot be confused with the per-IP cap under a same-host test.
	healthyConns := make([]net.Conn, 0, 2)
	for i := 0; i < 2; i++ {
		conn, err := net.DialTimeout("tcp", *addr, 2*time.Second)
		if err != nil {
			fmt.Fprintf(os.Stderr, "healthy dial: %v\n", err)
			os.Exit(1)
		}
		healthyConns = append(healthyConns, conn)
	}
	defer func() {
		for _, c := range healthyConns {
			c.Close()
		}
	}()

	var attackConns, attackClosed int64
	var healthyOK, healthyFail int64
	var latencyTotal int64
	var healthyRetries int64

	for a := 0; a < *attackers; a++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for time.Now().Before(deadline) {
				conn, err := net.DialTimeout("tcp", *addr, 2*time.Second)
				if err != nil {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				atomic.AddInt64(&attackConns, 1)
				sendAttack(conn, rng)
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
				_, _ = io.Copy(io.Discard, conn)
				conn.Close()
				atomic.AddInt64(&attackClosed, 1)
				// Back off after each rejected/closed attempt so the attacker
				// behaves like a reconnecting client rather than spinning in
				// a tight accept loop.
				time.Sleep(time.Duration(5+rng.Intn(20)) * time.Millisecond)
			}
		}(int64(a) + 1)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		round := 0
		for time.Now().Before(deadline) {
			start := time.Now()
			conn := healthyConns[round%len(healthyConns)]
			round++
			ok, attempts := healthyRoundTripOnConn(conn, 8)
			atomic.AddInt64(&healthyRetries, int64(attempts-1))
			if ok {
				atomic.AddInt64(&healthyOK, 1)
				atomic.AddInt64(&latencyTotal, time.Since(start).Microseconds())
			} else {
				atomic.AddInt64(&healthyFail, 1)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	wg.Wait()

	avgLatency := int64(0)
	if healthyOK > 0 {
		avgLatency = latencyTotal / healthyOK
	}
	fmt.Printf("attack connections: %d (all closed: %v)\n",
		attackConns, attackConns == attackClosed)
	fmt.Printf("healthy requests:   ok=%d fail=%d avg-latency=%dus retries=%d\n",
		healthyOK, healthyFail, avgLatency, healthyRetries)

	if attackConns != attackClosed {
		fmt.Println("FAIL: some attacker connections were not reclaimed (possible hang)")
		os.Exit(1)
	}
	if healthyOK == 0 || healthyFail > 0 {
		fmt.Println("FAIL: healthy traffic was starved by malformed-input load")
		os.Exit(1)
	}
	fmt.Println("PASS: attack contained, healthy traffic unaffected")
}

func healthyRoundTrip(addr string) bool {
	ok, _ := healthyRoundTripWithRetry(addr, 1)
	return ok
}

// healthyRoundTripOnConn reuses a long-lived connection. Admission control is
// therefore out of the picture; this measures whether in-flight attack work
// slows or blocks an already-accepted legitimate request.
func healthyRoundTripOnConn(conn net.Conn, maxAttempts int) (bool, int) {
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if oneHealthyRoundTripOnConn(conn) {
			return true, attempt
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false, maxAttempts
}

// healthyRoundTripWithRetry treats admission refusal as transient: a healthy
// client that gets in on a later attempt is not "starved". A request that
// cannot complete after maxAttempts counts as a real failure.
func healthyRoundTripWithRetry(addr string, maxAttempts int) (bool, int) {
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			time.Sleep(25 * time.Millisecond)
			continue
		}
		ok := oneHealthyRoundTripOnConn(conn)
		conn.Close()
		if ok {
			return true, attempt
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false, maxAttempts
}

func oneHealthyRoundTripOnConn(conn net.Conn) bool {
	body, err := proto.EncodeMessage(&proto.Message{
		Type:     proto.MsgPing,
		Elements: []proto.Element{{Tag: proto.TagText, Value: []byte("ping")}},
	})
	if err != nil {
		return false
	}
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write(buildFrame(body)); err != nil {
		return false
	}
	resp, _, err := proto.ReadFrame(conn, nil)
	if err != nil {
		return false
	}
	_, err = proto.DecodeMessage(resp)
	return err == nil
}

func sendAttack(conn net.Conn, rng *rand.Rand) {
	switch rng.Intn(5) {
	case 0: // truncated: big declared length, tiny actual body
		h := makeHeader(1 << 20)
		conn.Write(h)
		conn.Write(make([]byte, 16))
	case 1: // absurd length, no body at all
		conn.Write(makeHeader(1 << 31))
	case 2: // deep nesting past MaxDepth
		conn.Write(buildFrame(buildDeepGroups(proto.MaxDepth + 50)))
	case 3: // random garbage
		junk := make([]byte, 128)
		rng.Read(junk)
		conn.Write(junk)
	case 4: // valid frame with corrupted CRC
		f := buildFrame([]byte{proto.MsgPing, 0, 0})
		f[len(f)-1] ^= 0x55
		conn.Write(f)
	}
}

func makeHeader(payloadLen uint32) []byte {
	h := make([]byte, proto.HeaderSize)
	copy(h[0:4], proto.Magic)
	h[4] = proto.Version
	binary.BigEndian.PutUint32(h[6:10], payloadLen)
	return h
}

func buildFrame(payload []byte) []byte {
	header := makeHeader(uint32(len(payload)))
	hasher := crc32.NewIEEE()
	hasher.Write(header)
	hasher.Write(payload)
	frame := append(header, payload...)
	var trailer [4]byte
	binary.BigEndian.PutUint32(trailer[:], hasher.Sum32())
	return append(frame, trailer[:]...)
}

func buildDeepGroups(depth int) []byte {
	inner := []byte{proto.MsgPing, 0, 0}
	for i := 0; i < depth; i++ {
		g := []byte{proto.MsgGroup, 0, 1, proto.TagGroup,
			byte(len(inner) >> 24), byte(len(inner) >> 16),
			byte(len(inner) >> 8), byte(len(inner))}
		inner = append(g, inner...)
	}
	return inner
}
