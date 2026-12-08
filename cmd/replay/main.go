package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"deterministic-replay/internal/replay"
)

func main() {
	input := flag.String("input", "", "path to JSONL operation log (- for stdin)")
	resultsOut := flag.String("results", "", "path for canonical result JSONL (- or empty for stdout)")
	anomaliesOut := flag.String("anomalies", "", "path for anomaly ledger JSONL (- for stdout alongside results is not allowed)")
	summaryOut := flag.String("summary", "", "path for summary JSON (- for stdout)")
	mode := flag.String("mode", replay.ModeParallel, "replay mode: parallel|sequential")
	shards := flag.Int("shards", runtime.NumCPU(), "number of shard-affine workers (parallel mode)")
	maxInFlight := flag.Int("max-in-flight", 4096, "maximum records processed concurrently (memory bound)")
	printMem := flag.Bool("print-mem", false, "append peak heap stats to stderr")
	flag.Parse()

	if *input == "" {
		fatalf("missing required -input")
	}
	if *mode != replay.ModeParallel && *mode != replay.ModeSequential {
		fatalf("invalid -mode %q", *mode)
	}

	in, closeIn, err := openInput(*input)
	if err != nil {
		fatalf("open input: %v", err)
	}
	defer closeIn()

	resultSink, closeResults, err := openSink(*resultsOut, "results.jsonl")
	if err != nil {
		fatalf("open results: %v", err)
	}
	defer closeResults()
	anomalySink, closeAnomalies, err := openSink(*anomaliesOut, "anomalies.jsonl")
	if err != nil {
		fatalf("open anomalies: %v", err)
	}
	defer closeAnomalies()
	summarySink, closeSummary, err := openSink(*summaryOut, "summary.json")
	if err != nil {
		fatalf("open summary: %v", err)
	}
	defer closeSummary()

	engine := replay.NewEngine(replay.Config{
		Mode:        *mode,
		ShardCount:  *shards,
		MaxInFlight: *maxInFlight,
	}, resultSink, anomalySink)

	reader := replay.NewStreamReader(in)
	summary, err := engine.Run(reader)
	if err != nil {
		fatalf("replay failed: %v", err)
	}
	if err := replay.WriteSummary(summarySink, summary); err != nil {
		fatalf("write summary: %v", err)
	}

	if *printMem {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		fmt.Fprintf(os.Stderr,
			"peak_heap_bytes=%d peak_heap_mib=%.2f total_alloc_bytes=%d peak_in_flight=%d\n",
			ms.HeapAlloc, float64(ms.HeapAlloc)/1024/1024, ms.TotalAlloc, engine.PeakInFlight())
	}
}

func openInput(path string) (io.Reader, func(), error) {
	if path == "-" {
		return os.Stdin, func() {}, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	return f, func() { _ = f.Close() }, nil
}

// openSink maps empty to a default file name, "-" to stdout, everything
// else to a regular file. File names are not embedded in any output, so
// defaults never affect the deterministic hashes.
func openSink(path, defaultName string) (io.Writer, func(), error) {
	switch path {
	case "":
		f, err := os.Create(defaultName)
		if err != nil {
			return nil, nil, err
		}
		return f, func() { _ = f.Close() }, nil
	case "-":
		return os.Stdout, func() {}, nil
	default:
		f, err := os.Create(path)
		if err != nil {
			return nil, nil, err
		}
		return f, func() { _ = f.Close() }, nil
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "replay: "+format+"\n", args...)
	os.Exit(1)
}
