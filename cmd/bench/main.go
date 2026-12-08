// Command bench stresses the MVCC store with concurrent writers,
// long-running scan transactions, point readers and an aggressive
// background GC, then checks the snapshot-isolation SLOs:
//
//	mixed-version scans      must be 0
//	read errors              must be 0
//	read tail latency (p99)  must be <= 150ms
//	steady-state read latency must not keep rising
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"snapshotmvcc/mvcc"
)

const tailSLO = 150 * time.Millisecond

func key(batch, i int) string { return fmt.Sprintf("b%05d-k%02d", batch, i) }

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p * float64(len(sorted)-1))
	return sorted[idx]
}

func main() {
	var (
		duration     = flag.Duration("duration", 10*time.Second, "benchmark duration")
		numBatches   = flag.Int("batches", 2000, "number of key batches")
		keysPerBatch = flag.Int("keys-per-batch", 10, "keys written atomically per commit")
		numWriters   = flag.Int("writers", 4, "concurrent writer goroutines")
		numScanners  = flag.Int("scanners", 3, "concurrent long-scan transactions")
		numPoint     = flag.Int("point-readers", 4, "concurrent point-read goroutines")
		gcInterval   = flag.Duration("gc-interval", 5*time.Millisecond, "delay between GC passes")
		gcBatch      = flag.Int("gc-batch", 2000, "max chains reclaimed per GC pass")
	)
	flag.Parse()

	store := mvcc.NewStore()
	for b := 0; b < *numBatches; b++ {
		w := make(map[string][]byte, *keysPerBatch)
		for i := 0; i < *keysPerBatch; i++ {
			w[key(b, i)] = []byte("0")
		}
		store.Commit(w)
	}

	stop := make(chan struct{})
	var mixedVersions, readErrors, scans, pointReads atomic.Int64

	var latMu sync.Mutex
	scanLat := []time.Duration{}
	pointLat := []time.Duration{}
	// Per-second p99 of point reads, to detect a rising trend.
	windowLat := map[int64][]time.Duration{}
	record := func(d time.Duration, dst *[]time.Duration) {
		latMu.Lock()
		*dst = append(*dst, d)
		latMu.Unlock()
	}

	var wg sync.WaitGroup

	// Writers: each commit rewrites one whole batch with the same value,
	// so a consistent snapshot must see identical values across a batch.
	for w := 0; w < *numWriters; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for round := 1; ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				b := (seed*7919 + round) % *numBatches
				val := []byte(fmt.Sprintf("%d", round))
				wr := make(map[string][]byte, *keysPerBatch)
				for i := 0; i < *keysPerBatch; i++ {
					wr[key(b, i)] = val
				}
				store.Commit(wr)
			}
		}(w)
	}

	// Background GC: bounded work per pass; allowed to lag behind.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(*gcInterval):
				store.GC(*gcBatch)
			}
		}
	}()

	start := time.Now()

	// Long scans: snapshot the key space, read every key, and verify
	// that each batch is all-or-nothing at a single value.
	for r := 0; r < *numScanners; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				t0 := time.Now()
				sn := store.Begin()
				keys := sn.Keys()
				vals, missing := sn.GetMany(keys)
				sn.Close()
				bad := false
				if len(missing) > 0 {
					readErrors.Add(int64(len(missing)))
					bad = true
				}
				if !bad {
					for b := 0; b < *numBatches; b++ {
						want := ""
						for i := 0; i < *keysPerBatch; i++ {
							v, ok := vals[key(b, i)]
							if !ok {
								readErrors.Add(1)
								bad = true
								break
							}
							if i == 0 {
								want = string(v)
							} else if string(v) != want {
								mixedVersions.Add(1)
								bad = true
								break
							}
						}
						if bad {
							break
						}
					}
				}
				scans.Add(1)
				record(time.Since(t0), &scanLat)
			}
		}()
	}

	// Point readers: steady-state latency probe.
	for p := 0; p < *numPoint; p++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				k := key((seed*104729+n)%*numBatches, n%*keysPerBatch)
				t0 := time.Now()
				sn := store.Begin()
				_, ok := sn.Get(k)
				sn.Close()
				if !ok {
					readErrors.Add(1)
				}
				d := time.Since(t0)
				pointReads.Add(1)
				latMu.Lock()
				pointLat = append(pointLat, d)
				windowLat[time.Since(start).Truncate(time.Second).Milliseconds()/1000] = append(
					windowLat[time.Since(start).Truncate(time.Second).Milliseconds()/1000], d)
				latMu.Unlock()
			}
		}(p)
	}

	time.Sleep(*duration)
	close(stop)
	wg.Wait()

	sort.Slice(scanLat, func(i, j int) bool { return scanLat[i] < scanLat[j] })
	sort.Slice(pointLat, func(i, j int) bool { return pointLat[i] < pointLat[j] })

	fmt.Printf("duration=%v batches=%d keys/batch=%d writers=%d scanners=%d point-readers=%d\n",
		*duration, *numBatches, *keysPerBatch, *numWriters, *numScanners, *numPoint)
	fmt.Printf("scans=%d point-reads=%d retained-versions=%d\n",
		scans.Load(), pointReads.Load(), store.TotalVersions())
	fmt.Printf("mixed-version-scans=%d read-errors=%d\n", mixedVersions.Load(), readErrors.Load())
	fmt.Printf("scan latency:    p50=%v p99=%v max=%v\n",
		percentile(scanLat, 0.50), percentile(scanLat, 0.99), percentile(scanLat, 1.0))
	fmt.Printf("point latency:   p50=%v p99=%v max=%v\n",
		percentile(pointLat, 0.50), percentile(pointLat, 0.99), percentile(pointLat, 1.0))

	windows := make([]int64, 0, len(windowLat))
	for w := range windowLat {
		windows = append(windows, w)
	}
	sort.Slice(windows, func(i, j int) bool { return windows[i] < windows[j] })
	windowP99 := make([]time.Duration, 0, len(windows))
	for _, w := range windows {
		lat := windowLat[w]
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		p99 := percentile(lat, 0.99)
		windowP99 = append(windowP99, p99)
		fmt.Printf("point p99 @%2ds: %v\n", w+1, p99)
	}

	fail := false
	check := func(name string, ok bool) {
		status := "PASS"
		if !ok {
			status = "FAIL"
			fail = true
		}
		fmt.Printf("[%s] %s\n", status, name)
	}
	check("mixed-version scans == 0", mixedVersions.Load() == 0)
	check("read errors == 0", readErrors.Load() == 0)
	check("scan p99 <= 150ms", percentile(scanLat, 0.99) <= tailSLO)
	check("point p99 <= 150ms", percentile(pointLat, 0.99) <= tailSLO)
	if len(windowP99) >= 4 {
		first := windowP99[1] // skip warmup window 0
		last := windowP99[len(windowP99)-1]
		check("steady-state point p99 not rising (last <= 2x first)",
			first > 0 && last <= 2*first)
	}
	if fail {
		os.Exit(1)
	}
}
