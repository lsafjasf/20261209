package server

import "testing"

func TestFrameBudgetAllOrNothing(t *testing.T) {
	b := newFrameBudget(1024)
	if !b.tryAcquire(1000) {
		t.Fatal("first acquire should succeed")
	}
	if b.tryAcquire(30) {
		t.Fatal("acquire over limit must fail without partial charge")
	}
	if got := b.inUse(); got != 1000 {
		t.Fatalf("in-use = %d, want 1000", got)
	}
	b.release(1000)
	if got := b.inUse(); got != 0 {
		t.Fatalf("in-use after release = %d, want 0", got)
	}
	if !b.tryAcquire(1024) {
		t.Fatal("full-budget acquire after release should succeed")
	}
}

func TestIPCounterFairness(t *testing.T) {
	c := newIPCounter()
	for i := 0; i < 3; i++ {
		if !c.admit("10.0.0.1", 3) {
			t.Fatalf("admit %d should succeed", i)
		}
	}
	if c.admit("10.0.0.1", 3) {
		t.Fatal("fourth connection from same IP must be rejected")
	}
	// A different IP must not be affected.
	if !c.admit("10.0.0.2", 3) {
		t.Fatal("other IP must get its own slots")
	}
	c.release("10.0.0.1")
	if !c.admit("10.0.0.1", 3) {
		t.Fatal("slot should reopen after release")
	}
}
