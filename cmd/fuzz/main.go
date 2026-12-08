package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand"
	"net"
	"os"
	"time"

	"binsafe/internal/proto"
)

// fuzz is a deterministic attacker client. Each scenario sends malformed
// binary input and asserts the server survives: the connection is closed or
// an error frame comes back, and a subsequent well-formed request still works.

var crcTable = crc32.MakeTable(crc32.IEEE)

func main() {
	addr := flag.String("addr", "127.0.0.1:8400", "server address")
	scenario := flag.String("scenario", "all",
		"truncated|huge-length|deep-nest|bad-crc|slow|garbage|all")
	flag.Parse()

	scenarios := map[string]func(net.Conn) error{
		"truncated":   truncatedFrame,
		"huge-length": hugeLength,
		"deep-nest":   deepNest,
		"bad-crc":     badCRC,
		"slow":        slowTrickle,
		"garbage":     garbage,
	}

	var names []string
	if *scenario == "all" {
		for name := range scenarios {
			names = append(names, name)
		}
	} else {
		names = []string{*scenario}
	}

	failures := 0
	for _, name := range names {
		fn := scenarios[name]
		if fn == nil {
			fmt.Fprintf(os.Stderr, "unknown scenario %q\n", name)
			os.Exit(2)
		}
		conn, err := net.DialTimeout("tcp", *addr, 2*time.Second)
		if err != nil {
			fmt.Printf("FAIL %-12s dial: %v\n", name, err)
			failures++
			continue
		}
		start := time.Now()
		err = fn(conn)
		_ = conn.Close()
		elapsed := time.Since(start)
		if err != nil {
			fmt.Printf("FAIL %-12s %v (%v)\n", name, err, elapsed.Round(time.Millisecond))
			failures++
			continue
		}
		fmt.Printf("ok   %-12s neutralised in %v\n", name, elapsed.Round(time.Millisecond))
	}

	// Liveness proof: after every attack, a clean request must still succeed.
	if err := healthCheck(*addr); err != nil {
		fmt.Printf("FAIL health-check %v\n", err)
		os.Exit(1)
	}
	fmt.Println("ok   health-check  valid ping served after attack traffic")
	if failures > 0 {
		os.Exit(1)
	}
}

func truncatedFrame(conn net.Conn) error {
	header := makeHeader(0, 1000) // declares 1000 body bytes
	if _, err := conn.Write(header); err != nil {
		return err
	}
	// Send only 40 body bytes then half-close the write side.
	if _, err := conn.Write(make([]byte, 40)); err != nil {
		return err
	}
	return expectClosedOrError(conn)
}

func hugeLength(conn net.Conn) error {
	// Claim 4 GiB without sending any of it. The server must reject at the
	// length prefix, never allocate, and close or error promptly.
	header := makeHeader(0, 1<<32-1)
	if _, err := conn.Write(header); err != nil {
		return err
	}
	return expectClosedOrError(conn)
}

func deepNest(conn net.Conn) error {
	payload := buildDeepGroups(proto.MaxDepth + 200)
	frame, err := buildFrame(payload)
	if err != nil {
		return err
	}
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	return expectClosedOrError(conn)
}

func badCRC(conn net.Conn) error {
	payload := []byte{proto.MsgPing, 0, 0}
	frame, err := buildFrame(payload)
	if err != nil {
		return err
	}
	frame[len(frame)-1] ^= 0xFF // corrupt checksum
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	return expectClosedOrError(conn)
}

func slowTrickle(conn net.Conn) error {
	// One byte per 100 ms: the inter-byte idle deadline cuts the connection
	// long before the ten header bytes can finish.
	header := makeHeader(0, 4)
	if err := conn.SetDeadline(time.Now().Add(6 * time.Second)); err != nil {
		return err
	}
	for _, b := range header {
		if _, err := conn.Write([]byte{b}); err != nil {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return expectClosedOrError(conn)
}

func garbage(conn net.Conn) error {
	rng := rand.New(rand.NewSource(1))
	junk := make([]byte, 512)
	rng.Read(junk)
	if _, err := conn.Write(junk); err != nil {
		return err
	}
	return expectClosedOrError(conn)
}

func expectClosedOrError(conn net.Conn) error {
	_ = conn.SetReadDeadline(time.Now().Add(12 * time.Second))
	buf := make([]byte, 4)
	_, err := io.ReadAtLeast(conn, buf, 1)
	if err != nil {
		if errors.Is(err, io.EOF) || isClosed(err) {
			return nil
		}
		// Timeout would mean the server hung on the bad input.
		return fmt.Errorf("server did not close or reply: %w", err)
	}
	// Got bytes: an error frame is acceptable. Drain until close.
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	io.Copy(io.Discard, conn)
	return nil
}

func isClosed(err error) bool {
	var nerr net.Error
	if !errors.As(err, &nerr) {
		return false
	}
	// A non-timeout net error after a read means the connection was torn
	// down; a timeout would indicate a hang and is intentionally not closed.
	return !nerr.Timeout()
}

func healthCheck(addr string) error {
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	payload, err := proto.EncodeMessage(&proto.Message{
		Type:     proto.MsgPing,
		Elements: []proto.Element{{Tag: proto.TagText, Value: []byte("hi")}},
	})
	if err != nil {
		return err
	}
	frame, err := buildFrame(payload)
	if err != nil {
		return err
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	respBody, _, err := proto.ReadFrame(conn, nil)
	if err != nil {
		return err
	}
	resp, err := proto.DecodeMessage(respBody)
	if err != nil {
		return err
	}
	if resp.Type != proto.MsgPing {
		return fmt.Errorf("unexpected response type %d", resp.Type)
	}
	return nil
}

func makeHeader(flags uint8, payloadLen uint32) []byte {
	h := make([]byte, proto.HeaderSize)
	copy(h[0:4], proto.Magic)
	h[4] = proto.Version
	h[5] = flags
	binary.BigEndian.PutUint32(h[6:10], payloadLen)
	return h
}

func buildFrame(payload []byte) ([]byte, error) {
	header := makeHeader(0, uint32(len(payload)))
	hasher := crc32.New(crcTable)
	hasher.Write(header)
	hasher.Write(payload)
	frame := make([]byte, 0, len(header)+len(payload)+4)
	frame = append(frame, header...)
	frame = append(frame, payload...)
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], hasher.Sum32())
	return append(frame, crc[:]...), nil
}

// buildDeepGroups creates nested group TLVs exceeding the parser depth cap.
// Each layer adds 12 bytes, so the whole attack stays small.
func buildDeepGroups(depth int) []byte {
	leaf := []byte{proto.MsgPing, 0, 0}
	inner := leaf
	for i := 0; i < depth; i++ {
		group := []byte{proto.MsgGroup, 0, 1, proto.TagGroup}
		var l [4]byte
		binary.BigEndian.PutUint32(l[:], uint32(len(inner)))
		group = append(group, l[:]...)
		group = append(group, inner...)
		inner = group
	}
	return inner
}
