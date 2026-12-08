package main

import (
	"flag"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"tenantdir/tenantdir"
)

type config struct {
	tenants     int
	dirsPerTen  int
	renamers    int
	resolvers   int
	duration    time.Duration
	renameDrain time.Duration
}

type counters struct {
	resolves      atomic.Int64
	resolveErrors atomic.Int64
	tornSightings atomic.Int64
	crossTenant   atomic.Int64
	renames       atomic.Int64
}

func main() {
	cfg := config{}
	flag.IntVar(&cfg.tenants, "tenants", 6, "number of tenants")
	flag.IntVar(&cfg.dirsPerTen, "dirs", 24, "directories per tenant")
	flag.IntVar(&cfg.renamers, "renamers", 3, "rename goroutines per tenant")
	flag.IntVar(&cfg.resolvers, "resolvers", 12, "resolver goroutines total")
	flag.DurationVar(&cfg.duration, "duration", 10*time.Second, "load duration")
	flag.DurationVar(&cfg.renameDrain, "drain", 0, "extra post-rename drain window")
	flag.Parse()

	store := tenantdir.NewStore()
	store.SetDefaultRenameDrain(cfg.renameDrain)
	ids := make([]tenantdir.TenantID, cfg.tenants)
	for i := range ids {
		id := tenantdir.TenantID(fmt.Sprintf("tenant-%02d", i))
		ids[i] = id
		store.CreateTenant(id)
		for d := 0; d < cfg.dirsPerTen; d++ {
			base := fmt.Sprintf("/%s-d%02d", id, d)
			if err := store.MkdirBare(id, base); err != nil {
				panic(err)
			}
			for f := 0; f < 4; f++ {
				if _, err := store.CreateFile(id, fmt.Sprintf("%s/f%d", base, f)); err != nil {
					panic(err)
				}
			}
		}
	}

	var c counters
	var lmu sync.Mutex
	var allSamples []time.Duration

	var wg sync.WaitGroup
	stop := time.Now().Add(cfg.duration)

	for ti, id := range ids {
		for w := 0; w < cfg.renamers; w++ {
			wg.Add(1)
			go func(id tenantdir.TenantID, worker int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(time.Now().UnixNano()))
				for time.Now().Before(stop) {
					d := rng.Intn(cfg.dirsPerTen)
					from := fmt.Sprintf("/%s-d%02d", id, d)
					to := fmt.Sprintf("/%s-d%02d-tmp", id, d)
					if err := store.Rename(id, from, to); err == nil {
						c.renames.Add(1)
						if err2 := store.Rename(id, to, from); err2 == nil {
							c.renames.Add(1)
						}
					}
				}
			}(id, w)
		}
		_ = ti
	}

	for r := 0; r < cfg.resolvers; r++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(seed)))
			local := make([]time.Duration, 0, 4096)
			for time.Now().Before(stop) {
				id := ids[rng.Intn(cfg.tenants)]
				d := rng.Intn(cfg.dirsPerTen)
				oldName := fmt.Sprintf("/%s-d%02d", id, d)
				tmpName := fmt.Sprintf("/%s-d%02d-tmp", id, d)
				start := time.Now()
				if !store.RenameInvariantHolds(id, oldName, tmpName, "f0") {
					c.tornSightings.Add(1)
				}
				idIdx := 0
				for k, v := range ids {
					if v == id {
						idIdx = k
						break
					}
				}
				otherIdx := (idIdx + 1 + rng.Intn(cfg.tenants-1)) % cfg.tenants
				other := ids[otherIdx]
				if ok, _ := store.Exists(other, oldName); ok {
					c.crossTenant.Add(1)
				}
				if _, err := store.ResolveScoped(other, id, oldName); err == nil {
					c.crossTenant.Add(1)
				}
				if store.ResolveVisibleChild(id, oldName, tmpName, "f1") {
					c.resolves.Add(1)
				} else {
					c.resolveErrors.Add(1)
				}
				elapsed := time.Since(start)
				local = append(local, elapsed)
			}
			lmu.Lock()
			allSamples = append(allSamples, local...)
			lmu.Unlock()
		}(r)
	}

	wg.Wait()

	p50, p99, p999, max := percentiles(allSamples)
	report(&cfg, &c, len(allSamples), p50, p99, p999, max)
}
