package replay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// runReplay executes the given JSONL input under a config and returns
// the raw result/anomaly streams plus the summary.
func runReplay(t *testing.T, input string, cfg Config) ([]byte, []byte, *Summary) {
	t.Helper()
	var results, anomalies bytes.Buffer
	engine := NewEngine(cfg, &results, &anomalies)
	summary, err := engine.Run(NewStreamReader(strings.NewReader(input)))
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	return results.Bytes(), anomalies.Bytes(), summary
}

func validLine(seq int64) string {
	return fmt.Sprintf(
		`{"seq":%d,"ts_ms":1767225600000,"actor":"actor-%d","op":"query","op_id":"op-%d","payload":{"account":"acct"}}`+"\n",
		seq, seq%7, seq)
}

func TestDeterminismAcrossModesAndShards(t *testing.T) {
	var sb strings.Builder
	for i := int64(1); i <= 20000; i++ {
		if i%37 == 0 {
			sb.WriteString("{broken json\n")
			continue
		}
		sb.WriteString(validLine(i))
	}
	input := sb.String()

	configs := []Config{
		{Mode: ModeSequential, ShardCount: 1, MaxInFlight: 256},
		{Mode: ModeParallel, ShardCount: 2, MaxInFlight: 256},
		{Mode: ModeParallel, ShardCount: 8, MaxInFlight: 256},
		{Mode: ModeParallel, ShardCount: 16, MaxInFlight: 16},
	}
	var refResult, refAnomaly []byte
	var refSummary *Summary
	for idx, cfg := range configs {
		results, anomalies, summary := runReplay(t, input, cfg)
		if idx == 0 {
			refResult, refAnomaly, refSummary = results, anomalies, summary
			continue
		}
		if !bytes.Equal(results, refResult) {
			t.Fatalf("config %d: result stream diverged", idx)
		}
		if !bytes.Equal(anomalies, refAnomaly) {
			t.Fatalf("config %d: anomaly stream diverged", idx)
		}
		if summary.ResultHash != refSummary.ResultHash ||
			summary.AnomalyHash != refSummary.AnomalyHash {
			t.Fatalf("config %d: summary hashes diverged", idx)
		}
	}
}

func TestSourceOrderPreservedUnderParallelism(t *testing.T) {
	var sb strings.Builder
	for i := int64(1); i <= 50000; i++ {
		sb.WriteString(validLine(i))
	}
	results, _, _ := runReplay(t, sb.String(),
		Config{Mode: ModeParallel, ShardCount: 32, MaxInFlight: 1024})

	var prev int64
	count := 0
	for _, line := range bytes.Split(results, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rl resultLine
		if err := json.Unmarshal(line, &rl); err != nil {
			t.Fatalf("decode result: %v", err)
		}
		if rl.LineNo <= prev {
			t.Fatalf("order drift at position %d: line_no=%d after %d", count, rl.LineNo, prev)
		}
		if rl.Seq != rl.LineNo {
			t.Fatalf("seq/line mismatch: seq=%d line=%d", rl.Seq, rl.LineNo)
		}
		prev = rl.LineNo
		count++
	}
	if count != 50000 {
		t.Fatalf("expected 50000 ordered results, got %d", count)
	}
}

func TestEveryAnomalyIsRecordedAndLocated(t *testing.T) {
	input := strings.Join([]string{
		validLine(1),
		"not-json-at-all\n",
		"\n",
		`{"seq":0,"ts_ms":1,"actor":"a","op":"query","payload":{}}` + "\n",
		`{"seq":2,"ts_ms":0,"actor":"a","op":"query","payload":{}}` + "\n",
		`{"seq":3,"ts_ms":1,"actor":"","op":"query","payload":{}}` + "\n",
		`{"seq":4,"ts_ms":1,"actor":"a","op":"frob","payload":{}}` + "\n",
		validLine(5),
		`{"seq":5,"ts_ms":1767225600000,"actor":"a","op":"query","payload":{"account":"x"}}` + "\n",
		validLine(6),
	}, "")

	_, anomalies, summary := runReplay(t, input,
		Config{Mode: ModeParallel, ShardCount: 4, MaxInFlight: 64})

	if summary.TotalLines != 10 {
		t.Fatalf("expected all 10 lines accounted for, got %d", summary.TotalLines)
	}
	if summary.AnomalyRecords != 7 {
		t.Fatalf("expected 7 anomalies, got %d", summary.AnomalyRecords)
	}

	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "log.jsonl")
	if err := os.WriteFile(sourcePath, []byte(input), 0o600); err != nil {
		t.Fatal(err)
	}
	ledgerPath := filepath.Join(dir, "anomalies.jsonl")
	if err := os.WriteFile(ledgerPath, anomalies, 0o600); err != nil {
		t.Fatal(err)
	}

	// Re-derive physical line numbers from byte offsets and cross-check.
	source, _ := os.ReadFile(sourcePath)
	for _, line := range bytes.Split(anomalies, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var entry anomalyLine
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("decode anomaly: %v", err)
		}
		physical := int64(1)
		for i := int64(0); i < entry.ByteOffset; i++ {
			if source[i] == '\n' {
				physical++
			}
		}
		if physical != entry.LineNo {
			t.Fatalf("offset/line mismatch: entry line %d resolves to %d", entry.LineNo, physical)
		}
	}
}

func TestPanicIsRecoveredAsDeterministicAnomaly(t *testing.T) {
	original := handleFn
	handleFn = func(rec *Record) Outcome {
		if rec.Op == OpDelete {
			panic("simulated deterministic failure")
		}
		return Handle(rec)
	}
	defer func() { handleFn = original }()

	input := strings.Join([]string{
		validLine(1),
		`{"seq":2,"ts_ms":1767225600000,"actor":"a","op":"delete","op_id":"d","payload":{"account":"x"}}` + "\n",
		validLine(3),
	}, "")

	first, anomaliesFirst, _ := runReplay(t, input,
		Config{Mode: ModeParallel, ShardCount: 8, MaxInFlight: 32})
	second, anomaliesSecond, _ := runReplay(t, input,
		Config{Mode: ModeParallel, ShardCount: 8, MaxInFlight: 32})

	if !bytes.Equal(anomaliesFirst, anomaliesSecond) {
		t.Fatal("panic anomaly ledger is not deterministic across runs")
	}
	if !bytes.Contains(anomaliesFirst, []byte(ErrHandlerPanic)) {
		t.Fatal("expected HANDLER_PANIC code in ledger")
	}
	if bytes.Contains(anomaliesFirst, []byte("goroutine")) ||
		bytes.Contains(anomaliesFirst, []byte(".go:")) {
		t.Fatal("ledger must not embed runtime stack traces")
	}
	if !bytes.Equal(first, second) {
		t.Fatal("result stream changed across runs after panic recovery")
	}
	// The good records before and after the panic must still appear.
	if strings.Count(string(first), `"status":"ok"`) != 2 {
		t.Fatal("non-panicking records must still be replayed")
	}
}

func TestMemoryStaysBoundedForLargeInput(t *testing.T) {
	// Produce far more records than the in-flight ceiling and confirm the
	// engine never queues beyond it while completing every record.
	var sb strings.Builder
	const total = 200000
	for i := int64(1); i <= total; i++ {
		sb.WriteString(validLine(i))
	}

	var results, anomalies bytes.Buffer
	engine := NewEngine(Config{
		Mode: ModeParallel, ShardCount: runtime.NumCPU(), MaxInFlight: 128,
	}, &results, &anomalies)
	summary, err := engine.Run(NewStreamReader(strings.NewReader(sb.String())))
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if engine.PeakInFlight() > 128 {
		t.Fatalf("in-flight exceeded bound: peak=%d", engine.PeakInFlight())
	}
	if summary.ReplayedRecords != total {
		t.Fatalf("lost records: got %d want %d", summary.ReplayedRecords, total)
	}

	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	// The whole 200k-line input is held in the test's strings.Builder;
	// the engine itself must stay well under the 512 MiB budget. Here we
	// assert a conservative engine-side ceiling of 128 MiB.
	if ms.HeapAlloc > 128*1024*1024 {
		t.Fatalf("heap too large: %d bytes", ms.HeapAlloc)
	}
}

func TestCRLFNormalizesIdentically(t *testing.T) {
	lf := validLine(1) + validLine(2)
	crlf := strings.ReplaceAll(lf, "\n", "\r\n")

	lfResults, lfAnomalies, lfSummary := runReplay(t, lf,
		Config{Mode: ModeParallel, ShardCount: 4, MaxInFlight: 16})
	crResults, crAnomalies, crSummary := runReplay(t, crlf,
		Config{Mode: ModeParallel, ShardCount: 4, MaxInFlight: 16})

	if !bytes.Equal(lfResults, crResults) || !bytes.Equal(lfAnomalies, crAnomalies) {
		t.Fatal("CRLF and LF inputs must produce identical output")
	}
	if lfSummary.ResultHash != crSummary.ResultHash {
		t.Fatal("CRLF changed result hash")
	}
}
