package mvcc

import (
	"fmt"
	"sync"
	"testing"
)

func putBatch(s *Store, batch int, tsValue uint64, keysPerBatch int) {
	w := make(map[string][]byte, keysPerBatch)
	for i := 0; i < keysPerBatch; i++ {
		k := fmt.Sprintf("b%03d-k%02d", batch, i)
		w[k] = []byte(fmt.Sprintf("%d", tsValue))
	}
	s.Commit(w)
}

func TestSnapshotSeesConsistentView(t *testing.T) {
	s := NewStore()
	putBatch(s, 0, 1, 4)

	sn := s.Begin()
	defer sn.Close()

	// Commit newer values after the snapshot opened.
	putBatch(s, 0, 2, 4)

	for i := 0; i < 4; i++ {
		got, ok := sn.Get(fmt.Sprintf("b000-k%02d", i))
		if !ok {
			t.Fatalf("key %d missing from snapshot", i)
		}
		if string(got) != "1" {
			t.Fatalf("snapshot saw new value %q, want old %q", got, "1")
		}
	}
}

func TestGCNeverReclaimsVersionsVisibleToSnapshot(t *testing.T) {
	s := NewStore()
	putBatch(s, 0, 1, 4)

	sn := s.Begin()
	defer sn.Close()

	// Churn many versions and run aggressive GC while the snapshot lives.
	for round := uint64(2); round < 50; round++ {
		putBatch(s, 0, round, 4)
		s.GC(0)
	}

	for i := 0; i < 4; i++ {
		got, ok := sn.Get(fmt.Sprintf("b000-k%02d", i))
		if !ok {
			t.Fatalf("GC reclaimed version visible to open snapshot (key %d)", i)
		}
		if string(got) != "1" {
			t.Fatalf("snapshot value changed to %q under GC", got)
		}
	}
}

func TestGCReclaimsAfterSnapshotClose(t *testing.T) {
	s := NewStore()
	putBatch(s, 0, 1, 2)

	sn := s.Begin()
	for round := uint64(2); round < 10; round++ {
		putBatch(s, 0, round, 2)
	}
	s.GC(0)
	if got := s.ChainLen("b000-k00"); got != 9 {
		t.Fatalf("chain len with open snapshot = %d, want 9", got)
	}

	sn.Close()
	s.GC(0)
	if got := s.ChainLen("b000-k00"); got != 1 {
		t.Fatalf("chain len after GC = %d, want 1", got)
	}
}

func TestDeleteAndTombstoneGC(t *testing.T) {
	s := NewStore()
	s.Commit(map[string][]byte{"a": []byte("1")})

	sn := s.Begin()
	s.Commit(map[string][]byte{"a": nil}) // delete

	if _, ok := sn.Get("a"); !ok {
		t.Fatal("snapshot must still see pre-delete value")
	}
	sn.Close()

	s.GC(0)
	if got := s.ChainLen("a"); got != 0 {
		t.Fatalf("tombstoned key retained, chain len = %d", got)
	}
}

// TestConcurrentScanConsistency is the regression test for the reported
// bug: long scans racing writers and GC must never observe a mixed
// batch (some keys old, some new) nor miss keys that existed at
// snapshot time.
func TestConcurrentScanConsistency(t *testing.T) {
	s := NewStore()
	const batches = 8
	const keysPerBatch = 8
	for b := 0; b < batches; b++ {
		putBatch(s, b, 0, keysPerBatch)
	}

	var readers sync.WaitGroup
	var background sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan error, 1024)

	// Writers: commit each batch atomically with the round number.
	for w := 0; w < 2; w++ {
		background.Add(1)
		go func(seed int) {
			defer background.Done()
			for round := uint64(1); ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				putBatch(s, (seed+int(round))%batches, round, keysPerBatch)
			}
		}(w)
	}

	// GC: aggressive, small batches, as soon as snapshots allow.
	background.Add(1)
	go func() {
		defer background.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.GC(16)
			}
		}
	}()

	// Long readers: scan every key in the snapshot and verify that each
	// batch is all-or-nothing at a single round value.
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for i := 0; i < 200; i++ {
				sn := s.Begin()
				keys := sn.Keys()
				seen := make(map[string]string)
				for _, k := range keys {
					v, ok := sn.Get(k)
					if !ok {
						errs <- fmt.Errorf("key %s listed but missing in snapshot", k)
						break
					}
					seen[k] = string(v)
				}
				for b := 0; b < batches; b++ {
					var want string
					first := true
					for i := 0; i < keysPerBatch; i++ {
						k := fmt.Sprintf("b%03d-k%02d", b, i)
						v, ok := seen[k]
						if !ok {
							errs <- fmt.Errorf("batch %d key %s missing from scan", b, k)
							continue
						}
						if first {
							want, first = v, false
						} else if v != want {
							errs <- fmt.Errorf("mixed versions in batch %d: %q and %q", b, want, v)
						}
					}
				}
				sn.Close()
			}
		}()
	}

	// Readers run a fixed number of scans; once they are done, stop the
	// writers and GC and report any collected error.
	readers.Wait()
	close(stop)
	background.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
}
