package main

import (
	"fmt"
	"os"
	"sort"
	"time"
)

func percentiles(samples []time.Duration) (p50, p99, p999, max time.Duration) {
	if len(samples) == 0 {
		return 0, 0, 0, 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) time.Duration {
		idx := int(float64(len(sorted)-1) * q)
		return sorted[idx]
	}
	return at(0.50), at(0.99), at(0.999), sorted[len(sorted)-1]
}

func report(cfg *config, c *counters, samples int, p50, p99, p999, max time.Duration) {
	fmt.Println("tenantdir rename-isolation benchmark")
	fmt.Printf("tenants=%d dirs/tenant=%d renamers/tenant=%d resolvers=%d duration=%s drain=%s\n",
		cfg.tenants, cfg.dirsPerTen, cfg.renamers, cfg.resolvers, cfg.duration, cfg.renameDrain)
	fmt.Println("---- throughput ----")
	fmt.Printf("renames=%d resolves=%d samples=%d\n",
		c.renames.Load(), c.resolves.Load(), samples)
	fmt.Println("---- correctness (must all be zero) ----")
	fmt.Printf("cross-tenant violations = %d\n", c.crossTenant.Load())
	fmt.Printf("torn rename sightings    = %d\n", c.tornSightings.Load())
	fmt.Printf("resolution errors        = %d\n", c.resolveErrors.Load())
	fmt.Println("---- resolve latency ----")
	fmt.Printf("p50=%s p99=%s p99.9=%s max=%s\n", p50, p99, p999, max)

	failed := false
	slo := 30 * time.Millisecond
	if c.crossTenant.Load() != 0 {
		failed = true
		fmt.Println("SLO FAIL: cross-tenant boundary violations must be 0")
	}
	if c.tornSightings.Load() != 0 || c.resolveErrors.Load() != 0 {
		failed = true
		fmt.Println("SLO FAIL: concurrent resolution errors must be 0")
	}
	if p99 > slo {
		failed = true
		fmt.Printf("SLO FAIL: resolve p99 %s exceeds %s\n", p99, slo)
	}
	if !failed {
		fmt.Println("SLO PASS: zero leakage, zero resolution errors, p99 <= 30ms")
		return
	}
	os.Exit(1)
}
