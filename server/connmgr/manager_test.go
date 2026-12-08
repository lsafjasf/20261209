package connmgr

import (
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeConn struct{ closed bool }

func (f *fakeConn) Close() error { f.closed = true; return nil }

func TestAcquireAndRelease(t *testing.T) {
	mgr := New(2)
	if err := mgr.Acquire(time.Second); err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	if err := mgr.Acquire(time.Second); err != nil {
		t.Fatalf("acquire 2: %v", err)
	}

	// Third acquisition exceeds capacity and must time out.
	start := time.Now()
	err := mgr.Acquire(50 * time.Millisecond)
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("err = %v, want ErrQueueTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("returned after %s, expected to wait", elapsed)
	}

	conn := &fakeConn{}
	id := mgr.Track(conn)
	if live := mgr.LiveCount(); live != 1 {
		t.Fatalf("live = %d, want 1", live)
	}
	mgr.Release(id)
	mgr.Release(id) // double release must not panic or corrupt the semaphore
	if live := mgr.LiveCount(); live != 0 {
		t.Fatalf("live after release = %d, want 0", live)
	}

	// Freed slot becomes available immediately.
	if err := mgr.Acquire(10 * time.Millisecond); err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
}

func TestCloseAllUnblocksAndRejects(t *testing.T) {
	mgr := New(1)
	if err := mgr.Acquire(time.Second); err != nil {
		t.Fatalf("acquire: %v", err)
	}
	conn := &fakeConn{}
	mgr.Track(conn)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := mgr.Acquire(time.Second)
		if !errors.Is(err, ErrManagerClosed) {
			t.Errorf("queued acquire err = %v, want ErrManagerClosed", err)
		}
	}()

	time.Sleep(20 * time.Millisecond)
	mgr.CloseAll()
	mgr.CloseAll() // idempotent
	wg.Wait()

	if !conn.closed {
		t.Fatal("tracked connection was not force-closed")
	}
	if err := mgr.Acquire(10 * time.Millisecond); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("post-close acquire err = %v, want ErrManagerClosed", err)
	}
}

func TestSnapshotCounters(t *testing.T) {
	mgr := New(4)
	for range 3 {
		if err := mgr.Acquire(time.Second); err != nil {
			t.Fatalf("acquire: %v", err)
		}
		id := mgr.Track(&fakeConn{})
		defer mgr.Release(id)
	}
	snap := mgr.Snapshot()
	if snap.Accepted != 3 || snap.Live != 3 {
		t.Fatalf("snapshot = %+v", snap)
	}
}
