package fragreasm

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

type fakeClock struct {
	now time.Time
}

func (f *fakeClock) Now() time.Time { return f.now }

func TestPendingBudgetBoundedUnderPressure(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 512
	cfg.MaxFragmentSize = 128
	cfg.MaxPendingBytes = 2048
	cfg.MaxPendingMessages = 3
	cfg.MaxFragmentsPerMessage = 64
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for id := uint64(0); id < 100; id++ {
		frame, err := EncodeFrame(id, 512, 0, bytes.Repeat([]byte{byte(id)}, 128))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Feed(frame); err != nil {
			t.Fatalf("Feed incomplete %d: %v", id, err)
		}
		stats := r.Stats()
		if stats.PendingBytes > cfg.MaxPendingBytes {
			t.Fatalf("PendingBytes = %d, limit %d", stats.PendingBytes, cfg.MaxPendingBytes)
		}
		if stats.PendingMessages > cfg.MaxPendingMessages {
			t.Fatalf("PendingMessages = %d, limit %d", stats.PendingMessages, cfg.MaxPendingMessages)
		}
	}
	assertNoMessages(t, c)
	stats := r.Stats()
	if stats.OverflowDropped == 0 {
		t.Fatal("expected overflow evictions")
	}
	if stats.HighWaterPendingBytes > cfg.MaxPendingBytes {
		t.Fatalf("high water %d exceeds budget %d", stats.HighWaterPendingBytes, cfg.MaxPendingBytes)
	}

	want := make([]messageSpec, 0, 20)
	for id := uint64(10000); id < 10020; id++ {
		spec := messageSpec{id: id, payload: bytes.Repeat([]byte("ok"), 32), frag: 64}
		want = append(want, spec)
		if err := r.Feed(appendAll(nil, framesFor(t, spec))); err != nil {
			t.Fatalf("Feed complete %d: %v", id, err)
		}
	}
	assertMessages(t, c.messages(), want)
}

func TestTimeoutReleaseWithin120Percent(t *testing.T) {
	clock := &fakeClock{now: time.Unix(0, 0)}
	cfg := DefaultConfig()
	cfg.FragmentTimeout = 100 * time.Millisecond
	cfg.SweepInterval = cfg.FragmentTimeout / 5
	cfg.Clock = clock.Now
	cfg.MaxMessageSize = 256
	cfg.MaxFragmentSize = 64
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	frame, err := EncodeFrame(1, 256, 0, bytes.Repeat([]byte("x"), 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(frame); err != nil {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(99 * time.Millisecond)
	r.Sweep()
	if stats := r.Stats(); stats.PendingMessages != 1 {
		t.Fatalf("released too early: %+v", stats)
	}
	clock.now = clock.now.Add(21 * time.Millisecond)
	r.Sweep()
	stats := r.Stats()
	if stats.PendingMessages != 0 || stats.PendingBytes != 0 {
		t.Fatalf("fragment not released by 120%% of timeout: %+v", stats)
	}
	if stats.TimedOutMessages != 1 {
		t.Fatalf("TimedOutMessages = %d, want 1", stats.TimedOutMessages)
	}
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrFragmentTimeout) {
		t.Fatalf("drops = %+v, want timeout", drops)
	}
}

func TestActivityExtendsFragmentDeadline(t *testing.T) {
	clock := &fakeClock{now: time.Unix(0, 0)}
	cfg := DefaultConfig()
	cfg.FragmentTimeout = 100 * time.Millisecond
	cfg.SweepInterval = 20 * time.Millisecond
	cfg.Clock = clock.Now
	cfg.MaxMessageSize = 128
	cfg.MaxFragmentSize = 32
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	for i := 0; i < 4; i++ {
		frame, err := EncodeFrame(2, 128, uint32(i*32), bytes.Repeat([]byte("y"), 32))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Feed(frame); err != nil {
			t.Fatal(err)
		}
		clock.now = clock.now.Add(30 * time.Millisecond)
		r.Sweep()
	}
	if stats := r.Stats(); stats.PendingMessages != 0 {
		t.Fatalf("message should be complete and released, got %+v", stats)
	}
	assertMessages(t, c.messages(), []messageSpec{{id: 2, payload: bytes.Repeat([]byte("y"), 128), frag: 32}})
}

func TestMalformedHeaderReleasesEverything(t *testing.T) {
	c := &collector{}
	cfg := DefaultConfig()
	cfg.MaxFragmentSize = 64
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	partial, err := EncodeFrame(1, 128, 0, bytes.Repeat([]byte("a"), 64))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(partial); err != nil {
		t.Fatal(err)
	}
	bad := append([]byte(nil), partial[:HeaderSize]...)
	bad[0] ^= 0xff
	if err := r.Feed(bad); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("Feed = %v, want ErrBadHeader", err)
	}
	assertNoMessages(t, c)
	stats := r.Stats()
	if stats.PendingMessages != 0 || stats.PendingBytes != 0 {
		t.Fatalf("pending state not released: %+v", stats)
	}
	if stats.ParseErrors != 1 || !stats.Broken {
		t.Fatalf("stats = %+v, want one parse error and broken stream", stats)
	}
	if err := r.Feed(nil); !errors.Is(err, ErrBadHeader) {
		t.Fatalf("second Feed = %v, want broken stream", err)
	}
}

func TestCloseReleasesLargePendingSet(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 1024
	cfg.MaxFragmentSize = 256
	cfg.MaxPendingBytes = 64 << 10
	cfg.MaxPendingMessages = 64
	c := &collector{}
	r := newTestReassembler(t, cfg, c)

	for id := uint64(0); id < 40; id++ {
		frame, err := EncodeFrame(id, 1024, 0, bytes.Repeat([]byte("z"), 64))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Feed(frame); err != nil {
			t.Fatal(err)
		}
	}
	before := r.Stats()
	if before.PendingMessages == 0 || before.PendingBytes == 0 {
		t.Fatalf("expected pending fragments, got %+v", before)
	}
	if before.PendingBytes > 1<<20 {
		t.Fatalf("per-connection memory exceeds 1 MiB: %d", before.PendingBytes)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	after := r.Stats()
	if after.PendingMessages != 0 || after.PendingBytes != 0 || after.PendingPayloadBytes != 0 {
		t.Fatalf("Close leaked state: %+v", after)
	}
	if after.CloseDropped != uint64(before.PendingMessages) {
		t.Fatalf("CloseDropped = %d, want %d", after.CloseDropped, before.PendingMessages)
	}
	assertNoMessages(t, c)
}

func TestOversizedFragmentIsDroppedWithoutKillingStream(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 64
	cfg.MaxFragmentSize = 32
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	tooBig, err := EncodeFrame(1, 64, 0, bytes.Repeat([]byte("q"), 33))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Feed(tooBig); err != nil {
		t.Fatalf("oversized frame should not be fatal: %v", err)
	}
	drops := c.dropEvents()
	if len(drops) != 1 || !errors.Is(drops[0].Reason, ErrFrameTooLarge) {
		t.Fatalf("drops = %+v, want frame-too-large", drops)
	}
	good := messageSpec{id: 2, payload: []byte("fine"), frag: 8}
	if err := r.Feed(appendAll(nil, framesFor(t, good))); err != nil {
		t.Fatal(err)
	}
	assertMessages(t, c.messages(), []messageSpec{good})
}

func TestMaxMessageWithMaxSpansFitsExactBudget(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMessageSize = 1024
	cfg.MaxFragmentSize = 64
	cfg.MaxFragmentsPerMessage = 16
	cfg.MaxPendingMessages = 1
	cfg.MaxPendingBytes = 1024 + messageOverheadBytes + 16*spanBytes
	if _, err := cfg.normalized(); err != nil {
		t.Fatalf("worst-case config should be valid: %v", err)
	}
	c := &collector{}
	r := newTestReassembler(t, cfg, c)
	defer r.Close()

	payload := bytes.Repeat([]byte("budget"), 171) // 1026 bytes, padded below
	payload = payload[:1024]
	frames := framesFor(t, messageSpec{id: 1, payload: payload, frag: 64})
	for i := len(frames) - 1; i >= 0; i-- {
		if err := r.Feed(frames[i]); err != nil {
			t.Fatalf("Feed frame %d: %v", i, err)
		}
	}
	assertMessages(t, c.messages(), []messageSpec{{id: 1, payload: payload, frag: 64}})
	if stats := r.Stats(); stats.PendingBytes != 0 || stats.OverflowDropped != 0 {
		t.Fatalf("unexpected pressure drop at exact worst-case budget: %+v", stats)
	}
}
