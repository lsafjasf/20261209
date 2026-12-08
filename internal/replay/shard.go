package replay

import "hash/fnv"

// ShardFor maps an actor key to a shard using FNV-1a 64-bit.
//
// FNV is a fixed, specification-defined hash: it does not depend on the
// Go runtime's randomized map hash seed, so the same actor always lands
// on the same shard on every machine and every run. Records with no
// actor (already an anomaly) deterministically land on shard 0.
func ShardFor(actor string, shards int) int {
	if shards <= 1 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(actor))
	return int(h.Sum64() % uint64(shards))
}
