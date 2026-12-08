package main

import (
	"fmt"
	"math/rand"

	"onlinemigrate/migrate"
)

func main() {
	reg := migrate.ExampleRegistry()
	oldStore := migrate.NewStore("accounts_v1")
	newStore := migrate.NewStore("accounts_v2")
	log := migrate.NewChangeLog()

	mgr := migrate.NewManager(migrate.Config{
		Registry: reg, OldStore: oldStore, NewStore: newStore, Log: log,
		FromVer: 1, ToVer: 2, ChunkSize: 5, Holder: "worker-1",
	})
	w := mgr.Writer()

	// 迁移前的存量数据（旧表 50 行）。
	for i := 1; i <= 50; i++ {
		id := fmt.Sprintf("acct-%03d", i)
		if err := w.Write(migrate.V1Record(id, fmt.Sprintf("%d.00", i), 1, false)); err != nil {
			panic(err)
		}
	}
	fmt.Printf("seed: old=%d rows, log=%d entries\n", oldStore.Len(), log.Len())

	// expand：开双写，之后注入约 5% 的新表瞬时故障，业务仍写旧表。
	if err := mgr.Expand(); err != nil {
		panic(err)
	}
	rng := rand.New(rand.NewSource(42))
	w.SetFailureHook(func(migrate.Record) bool { return rng.Float64() < 0.05 })

	// 迁移期间持续有在线写入，包括更新与删除。
	for i := 51; i <= 80; i++ {
		id := fmt.Sprintf("acct-%03d", i)
		_ = w.Write(migrate.V1Record(id, fmt.Sprintf("%d.50", i), 1, false))
	}
	for i := 1; i <= 10; i++ {
		id := fmt.Sprintf("acct-%03d", i)
		_ = w.Write(migrate.V1Record(id, "99.99", 2, false)) // 更新
	}
	_ = w.Write(migrate.V1Record("acct-020", "0.00", 3, true)) // 删除

	// 分页回填，可随时中断/重试，这里同步跑完。
	for {
		done, err := mgr.RunBackfillChunk()
		if err != nil {
			panic(err)
		}
		if done {
			break
		}
	}

	// 校验闸门：数据错误必须为 0。
	report, err := mgr.Verify()
	fmt.Printf("verify: errors=%d (old rows=%d, new rows=%d)\n",
		report.ErrorCount(), report.RowsOld, report.RowsNew)
	if err != nil {
		panic(err)
	}

	metrics := w.Metrics()
	fmt.Printf("writes: total=%d success=%d failed=%d retries=%d error_rate=%.4f\n",
		metrics.Total, metrics.Success, metrics.Failed, metrics.Retries, metrics.ErrorRate())
	bfStats := mgr.Backfiller().Stats()
	fmt.Printf("backfill: scanned=%d applied=%d stale_skipped=%d log_replayed=%d\n",
		bfStats.Scanned, bfStats.Applied, bfStats.SkippedStale, bfStats.LogReplayed)

	// 回滚演练：契约点之前随时可回滚。旧表全程是权威写入，
	// 回滚只关双写并核对一致性，旧表零数据丢失。
	rbReport, err := mgr.Rollback()
	if err != nil {
		panic(err)
	}
	fmt.Printf("rollback: phase=%s verify_errors=%d old_rows=%d\n",
		mgr.Phase(), rbReport.ErrorCount(), oldStore.Len())
}
