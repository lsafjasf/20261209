package store

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.MaxRecent = 64
	cfg.SnapshotEvery = 200
	return cfg
}

func newTestStore(t *testing.T, cfg Config) (*Store, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "idempotent-*")
	if err != nil {
		t.Fatal(err)
	}
	s, err := Open(dir, cfg)
	if err != nil {
		os.RemoveAll(dir)
		t.Fatal(err)
	}
	return s, dir
}

func reopen(t *testing.T, dir string, cfg Config) *Store {
	t.Helper()
	s, err := Open(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func tokenFor(i int) []byte {
	return []byte(fmt.Sprintf("token-%06d", i))
}

// A sequential retry of an acknowledged command must not create a second
// visible write, and the object content must stay correct.
func TestSequentialRetryIsIdempotent(t *testing.T) {
	s, dir := newTestStore(t, testConfig())
	defer os.RemoveAll(dir)

	cmd := Command{
		Token:   tokenFor(1),
		Key:     "obj-a",
		Payload: []byte("hello v1"),
	}
	first := s.Submit(cmd)
	if first.Status != StatusApplied {
		t.Fatalf("first submit = %v, want applied", first.Status)
	}
	if s.VisibleWrites() != 1 {
		t.Fatalf("visible writes = %d, want 1", s.VisibleWrites())
	}
	for i := 0; i < 50; i++ {
		res := s.Submit(cmd)
		if res.Status != StatusDuplicate {
			t.Fatalf("retry %d = %v, want duplicate", i, res.Status)
		}
		if res.CmdID != first.CmdID || res.Version != first.Version {
			t.Fatalf("retry identity drifted: %+v vs %+v", res, first)
		}
	}
	if s.VisibleWrites() != 1 {
		t.Fatalf("visible writes after retries = %d, want 1",
			s.VisibleWrites())
	}
	payload, version, err := s.Get("obj-a")
	if err != nil || string(payload) != "hello v1" || version != 1 {
		t.Fatalf("unexpected object state: %q v%d err=%v",
			payload, version, err)
	}
}

// A retry storm arriving while the first attempt is still in flight is
// coalesced by singleflight; exactly one write reaches the object.
func TestConcurrentRetriesCoalesce(t *testing.T) {
	s, dir := newTestStore(t, testConfig())
	defer os.RemoveAll(dir)

	cmd := Command{
		Token:   tokenFor(7),
		Key:     "obj-b",
		Payload: []byte("storm payload"),
	}
	const clients = 64
	var arrived atomic.Int64
	allRegistered := make(chan struct{})
	var hookOnce sync.Once
	s.commitHook = func() {
		hookOnce.Do(func() {
			<-allRegistered
		})
	}
	var wg sync.WaitGroup
	results := make([]Result, clients)
	start := make(chan struct{})
	for i := range clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if arrived.Add(1) == clients {
				close(allRegistered)
			}
			results[i] = s.Submit(cmd)
		}(i)
	}
	close(start)
	wg.Wait()

	var applied, duplicate int
	cmdID := results[0].CmdID
	for _, r := range results {
		if r.Err != nil {
			t.Fatalf("submit error: %v", r.Err)
		}
		if r.CmdID != cmdID {
			t.Fatalf("cmdID mismatch: %d vs %d", r.CmdID, cmdID)
		}
		switch r.Status {
		case StatusApplied:
			applied++
		case StatusDuplicate:
			duplicate++
		}
	}
	if applied != 1 || duplicate != clients-1 {
		t.Fatalf("applied=%d duplicate=%d, want 1/%d",
			applied, duplicate, clients-1)
	}
	if s.VisibleWrites() != 1 {
		t.Fatalf("visible writes = %d, want 1", s.VisibleWrites())
	}
}

// Distinct logical commands each write once; a later version must not be
// overwritten, and state survives a clean reopen.
func TestMultipleVersionsAndReopen(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)

	for v := 1; v <= 5; v++ {
		res := s.Submit(Command{
			Token:   tokenFor(v),
			Key:     "obj-a",
			Payload: []byte(fmt.Sprintf("v%d", v)),
		})
		if res.Status != StatusApplied || res.Version != uint64(v) {
			t.Fatalf("v%d result = %+v", v, res)
		}
	}
	if s.VisibleWrites() != 5 {
		t.Fatalf("visible writes = %d, want 5", s.VisibleWrites())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2 := reopen(t, dir, cfg)
	defer os.RemoveAll(dir)
	payload, version, err := s2.Get("obj-a")
	if err != nil {
		t.Fatal(err)
	}
	if string(payload) != "v5" || version != 5 {
		t.Fatalf("after reopen got %q v%d, want v5 v5", payload, version)
	}
	// Old command is still deduped after recovery.
	dup := s2.Submit(Command{
		Token:   tokenFor(1),
		Key:     "obj-a",
		Payload: []byte("v1"),
	})
	if dup.Status != StatusDuplicate {
		t.Fatalf("post-reopen retry = %v, want duplicate", dup.Status)
	}
	if s2.VisibleWrites() != 0 {
		t.Fatalf("reopen produced %d visible writes, want 0",
			s2.VisibleWrites())
	}
}

// Files left after a simulated crash (no Close) must recover through the
// fence: duplicate WAL records never create duplicate object installs and
// stale records never overwrite the newest content.
func TestCrashRecoveryFence(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)

	s.Submit(Command{Token: tokenFor(1), Key: "k", Payload: []byte("one")})
	s.Submit(Command{Token: tokenFor(2), Key: "k", Payload: []byte("two")})

	// Simulate a crash: drop the process without Close/cleanup.
	leakedWrites := s.VisibleWrites()

	s2 := reopen(t, dir, cfg)
	if s2.VisibleWrites() != 0 {
		t.Fatalf("replay created %d visible writes, want 0",
			s2.VisibleWrites())
	}
	payload, version, err := s2.Get("k")
	if err != nil || string(payload) != "two" || version != 2 {
		t.Fatalf("after crash got %q v%d err=%v, want two v2",
			payload, version, err)
	}

	// Replay again (another crash cycle): still zero duplicate installs.
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3 := reopen(t, dir, cfg)
	defer os.RemoveAll(dir)
	if s3.VisibleWrites() != 0 {
		t.Fatalf("second replay created %d visible writes",
			s3.VisibleWrites())
	}
	payload, version, _ = s3.Get("k")
	if string(payload) != "two" || version != 2 {
		t.Fatalf("second recovery got %q v%d", payload, version)
	}
	if leakedWrites != 2 {
		t.Fatalf("sanity: original writes = %d", leakedWrites)
	}
}

// The dedup table must stay bounded no matter how many commands run;
// checkpoints must also keep the WAL directory from growing forever.
func TestBoundedStateAndWal(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)
	defer os.RemoveAll(dir)

	const total = 1500
	for i := 1; i <= total; i++ {
		res := s.Submit(Command{
			Token:   tokenFor(i),
			Key:     fmt.Sprintf("key-%d", i),
			Payload: []byte(fmt.Sprintf("payload-%d", i)),
		})
		if res.Status != StatusApplied {
			t.Fatalf("cmd %d = %v", i, res.Status)
		}
	}
	if s.VisibleWrites() != total {
		t.Fatalf("visible writes = %d, want %d",
			s.VisibleWrites(), total)
	}
	if size := s.RecentSize(); size > cfg.MaxRecent {
		t.Fatalf("recent table = %d exceeds bound %d", size, cfg.MaxRecent)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	segs, err := walSegments(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(segs) > 2 {
		t.Fatalf("WAL segments after checkpoints = %d, want <= 2",
			len(segs))
	}
	snap, err := readSnapshot(dir)
	if err != nil || snap == nil {
		t.Fatalf("snapshot missing: err=%v", err)
	}
	if len(snap.Recent) > cfg.MaxRecent {
		t.Fatalf("snapshot recent = %d exceeds bound", len(snap.Recent))
	}
	if len(snap.Objects) != total {
		t.Fatalf("snapshot objects = %d, want %d",
			len(snap.Objects), total)
	}

	// Reopen: all objects remain correct after checkpoint-based truncation.
	s2 := reopen(t, dir, cfg)
	for i := 1; i <= total; i++ {
		payload, _, err := s2.Get(fmt.Sprintf("key-%d", i))
		if err != nil || string(payload) != fmt.Sprintf("payload-%d", i) {
			t.Fatalf("key-%d recovered wrong: %q err=%v", i, payload, err)
		}
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
}

// Reusing a token with different content is rejected rather than silently
// applied as a second, ambiguous write.
func TestTokenReuseMismatchRejected(t *testing.T) {
	s, dir := newTestStore(t, testConfig())
	defer os.RemoveAll(dir)

	if r := s.Submit(Command{
		Token: tokenFor(1), Key: "k1", Payload: []byte("a"),
	}); r.Status != StatusApplied {
		t.Fatalf("first = %v", r.Status)
	}
	r := s.Submit(Command{
		Token: tokenFor(1), Key: "k2", Payload: []byte("b"),
	})
	if r.Status != StatusRejected {
		t.Fatalf("mismatched reuse = %v, want rejected", r.Status)
	}
	if s.VisibleWrites() != 1 {
		t.Fatalf("visible writes = %d, want 1", s.VisibleWrites())
	}
}

// A torn final WAL frame (crash mid-append) is ignored on recovery and all
// fully synced records remain available.
func TestTornWalFrame(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)

	s.Submit(Command{Token: tokenFor(1), Key: "k", Payload: []byte("one")})
	segs, _ := walSegments(dir)
	path := segmentPath(dir, segs[len(segs)-1])
	if err := s.wal.close(); err != nil {
		t.Fatal(err)
	}

	// Append garbage that looks like the start of an unfinished frame.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0, 9, 1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s2 := reopen(t, dir, cfg)
	defer os.RemoveAll(dir)
	payload, _, err := s2.Get("k")
	if err != nil || string(payload) != "one" {
		t.Fatalf("recovered %q err=%v after torn frame", payload, err)
	}
}

func TestSubmitAfterClose(t *testing.T) {
	s, dir := newTestStore(t, testConfig())
	defer os.RemoveAll(dir)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	r := s.Submit(Command{Key: "x", Payload: []byte("y")})
	if r.Status != StatusRejected || r.Err != ErrStoreClosed {
		t.Fatalf("post-close submit = %+v", r)
	}
}

func TestSnapshotFileLayout(t *testing.T) {
	s, dir := newTestStore(t, testConfig())
	defer os.RemoveAll(dir)
	s.Submit(Command{Token: tokenFor(1), Key: "k", Payload: []byte("v")})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"objects", "wal", "snap"} {
		if info, err := os.Stat(filepath.Join(dir, sub)); err != nil ||
			!info.IsDir() {
			t.Fatalf("missing dir %s: %v", sub, err)
		}
	}
}

// Once a token ages out of the bounded table, a retry with the same content
// must still be stopped by the on-object fence: it is a Duplicate at the
// storage layer and never produces a second visible install.
func TestEvictedTokenRetryFencedAtObject(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)
	defer os.RemoveAll(dir)

	first := s.Submit(Command{
		Token: tokenFor(1), Key: "hot", Payload: []byte("original"),
	})
	if first.Status != StatusApplied {
		t.Fatalf("first = %v", first.Status)
	}
	// Flood the table with distinct tokens until tokenFor(1) is evicted.
	for i := 2; i < cfg.MaxRecent+10; i++ {
		if r := s.Submit(Command{
			Token:   tokenFor(i),
			Key:     fmt.Sprintf("cold-%d", i),
			Payload: []byte(fmt.Sprintf("p%d", i)),
		}); r.Status != StatusApplied {
			t.Fatalf("fill %d = %v", i, r.Status)
		}
	}
	if _, ok := s.recent[hashToken(tokenFor(1))]; ok {
		t.Fatal("token should have been evicted from LRU")
	}

	// Same content, same key, forgotten token: object fence dedupes it.
	retry := s.Submit(Command{
		Token: tokenFor(1), Key: "hot", Payload: []byte("original"),
	})
	if retry.Status != StatusDuplicate {
		t.Fatalf("evicted-token retry = %v, want duplicate", retry.Status)
	}
	if s.VisibleWrites() != int64(cfg.MaxRecent+9) {
		t.Fatalf("visible writes = %d, want %d",
			s.VisibleWrites(), cfg.MaxRecent+9)
	}
}

// Checkpoint + WAL truncation followed by a reopen must preserve every
// object and keep retries idempotent across the compacted boundary.
func TestRetryAcrossCheckpointBoundary(t *testing.T) {
	cfg := testConfig()
	s, dir := newTestStore(t, cfg)

	cmd := Command{
		Token: tokenFor(42), Key: "boundary", Payload: []byte("keep-me"),
	}
	if r := s.Submit(cmd); r.Status != StatusApplied {
		t.Fatalf("first = %v", r.Status)
	}
	// Force multiple checkpoints/rotations with other traffic.
	for i := 1000; i < 1000+cfg.SnapshotEvery*2+50; i++ {
		s.Submit(Command{
			Token:   tokenFor(i),
			Key:     fmt.Sprintf("bulk-%d", i),
			Payload: []byte("x"),
		})
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s2 := reopen(t, dir, cfg)
	defer os.RemoveAll(dir)
	payload, version, err := s2.Get("boundary")
	if err != nil || string(payload) != "keep-me" || version != 1 {
		t.Fatalf("boundary object = %q v%d err=%v", payload, version, err)
	}
	// The token was compacted out, so the object fence must still suppress
	// any duplicate visible write on retry.
	r := s2.Submit(cmd)
	if r.Status != StatusDuplicate {
		t.Fatalf("post-checkpoint retry = %v, want duplicate", r.Status)
	}
	if s2.VisibleWrites() != 0 {
		t.Fatalf("reopen wrote %d objects, want 0", s2.VisibleWrites())
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
}
