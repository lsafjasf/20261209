package server

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"testing"
	"time"

	"binsafe/internal/proto"
)

// buildExtremelyDeepGroups nests depth group TLVs in linear time by writing
// the leaf once and prepending each fixed-size group header into a pre-sized
// buffer. The parser must stop at MaxDepth (32) instead of recursing into a
// stack overflow, and the process must keep serving healthy requests.
func buildExtremelyDeepGroups(depth int) []byte {
	leaf := []byte{proto.MsgPing, 0, 0}
	headerLen := 12
	buf := make([]byte, depth*headerLen+len(leaf))
	copy(buf[depth*headerLen:], leaf)
	innerLen := len(leaf)
	for layer := depth - 1; layer >= 0; layer-- {
		off := layer * headerLen
		buf[off] = proto.MsgGroup
		buf[off+1] = 0
		buf[off+2] = 1
		buf[off+3] = proto.TagGroup
		binary.BigEndian.PutUint32(buf[off+4:off+8], uint32(innerLen))
		innerLen += headerLen
	}
	return buf
}

func TestExtremeNestingDoesNotCrash(t *testing.T) {
	srv := testServer(t, func(l *Limits) {
		// Give the large (1.2 MB) frame room to arrive; the point of this
		// test is parser depth, not the read deadline.
		l.FrameTimeout = 10 * time.Second
		l.HeaderTimeout = 10 * time.Second
		l.IdleReadTimeout = 10 * time.Second
	})

	conn := dial(t, srv)
	body := buildExtremelyDeepGroups(100_000)
	header := make([]byte, proto.HeaderSize)
	copy(header[0:4], proto.Magic)
	header[4] = proto.Version
	binary.BigEndian.PutUint32(header[6:10], uint32(len(body)))
	hasher := crc32.NewIEEE()
	hasher.Write(header)
	hasher.Write(body)
	wire := append(header, body...)
	var trailer [4]byte
	binary.BigEndian.PutUint32(trailer[:], hasher.Sum32())
	wire = append(wire, trailer[:]...)

	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(wire); err != nil && !isConnReset(err) && err != io.EOF {
		t.Fatalf("write deep frame: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.Copy(io.Discard, conn); err != nil && err != io.EOF {
		// A RST on close is the expected "drop the bad connection" path;
		// either a clean EOF or a reset proves the server stopped parsing.
		if !isConnReset(err) {
			t.Fatalf("drain: %v", err)
		}
	}

	if got := srv.Snapshot().PanicsRecovered; got != 0 {
		t.Fatalf("panics = %d, want 0 for 100k-deep input", got)
	}

	// The same server must still serve a healthy request immediately.
	healthy := dial(t, srv)
	if _, err := healthy.Write(validPingFrame(t)); err != nil {
		t.Fatal(err)
	}
	_ = healthy.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, _, err := proto.ReadFrame(healthy, nil); err != nil {
		t.Fatalf("healthy request after extreme nesting failed: %v", err)
	}
}
