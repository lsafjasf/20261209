package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

// lcg is a tiny, fully specified deterministic generator. It replaces
// math/rand so output does not depend on runtime seed semantics.
type lcg struct {
	state uint64
}

func (g *lcg) next() uint64 {
	// Numerical Recipes constants (64-bit), modulo 2^64 implicitly.
	g.state = g.state*6364136223846793005 + 1442695040888963407
	return g.state
}

func (g *lcg) intn(n int) int { return int(g.next() % uint64(n)) }

// lineSchema mirrors internal/replay.rawLine and is kept in sync
// deliberately; the generator and engine share no non-stdlib package.
type lineSchema struct {
	Seq       int64           `json:"seq"`
	Timestamp int64           `json:"ts_ms"`
	Actor     string          `json:"actor"`
	Op        string          `json:"op"`
	OpID      string          `json:"op_id"`
	Payload   json.RawMessage `json:"payload"`
}

// injection records every anomaly deliberately introduced, keyed by the
// 1-based physical line number. Tests diff this against the ledger.
type injection struct {
	LineNo int64  `json:"line_no"`
	Kind   string `json:"kind"`
}

// Fixed epoch base (2026-01-01T00:00:00Z) so generated timestamps never
// depend on the current date or machine clock.
const baseTimestampMs = int64(1767225600000)

var ops = []string{"create", "update", "delete", "query", "transfer"}

func main() {
	out := flag.String("out", "operations.jsonl", "output JSONL path")
	lines := flag.Int("lines", 100000, "number of physical lines to emit")
	actors := flag.Int("actors", 64, "number of distinct actor keys")
	seed := flag.Uint64("seed", 20261209, "deterministic RNG seed")
	anomalyPct := flag.Int("anomaly-pct", 3, "percentage of lines turned into anomalies (0-50)")
	manifest := flag.String("manifest", "", "optional path to write the injection manifest")
	flag.Parse()

	if *anomalyPct < 0 || *anomalyPct > 50 {
		fatalf("-anomaly-pct must be within [0,50]")
	}

	f, err := os.Create(*out)
	if err != nil {
		fatalf("create output: %v", err)
	}
	writer := bufio.NewWriterSize(f, 128*1024)
	rng := &lcg{state: *seed}
	var injected []injection

	for i := 1; i <= *lines; i++ {
		if rng.intn(100) < *anomalyPct {
			kind := writeAnomaly(writer, rng, int64(i))
			if kind != "" {
				injected = append(injected, injection{LineNo: int64(i), Kind: kind})
			}
			continue
		}
		writeNormal(writer, rng, int64(i), *actors)
	}
	if err := writer.Flush(); err != nil {
		fatalf("flush: %v", err)
	}
	if err := f.Close(); err != nil {
		fatalf("close: %v", err)
	}

	if *manifest != "" {
		writeManifest(*manifest, injected)
	}
	fmt.Fprintf(os.Stderr, "genlog: wrote %d lines, %d injected anomalies to %s\n",
		*lines, len(injected), *out)
}

func writeNormal(w *bufio.Writer, rng *lcg, seq int64, actorCount int) {
	actor := fmt.Sprintf("actor-%04d", rng.intn(actorCount))
	op := ops[rng.intn(len(ops))]
	rec := lineSchema{
		Seq:       seq,
		Timestamp: baseTimestampMs + seq*100,
		Actor:     actor,
		Op:        op,
		OpID:      fmt.Sprintf("op-%08d", seq),
		Payload:   payloadFor(rng, op),
	}
	writeJSONLine(w, rec)
}

func payloadFor(rng *lcg, op string) json.RawMessage {
	account := fmt.Sprintf("acct-%05d", rng.intn(2000))
	switch op {
	case "create":
		return mustJSON(map[string]any{"account": account, "balance": int64(rng.intn(100000))})
	case "update":
		return mustJSON(map[string]any{"account": account, "delta": int64(rng.intn(2000)) - 1000})
	case "delete", "query":
		return mustJSON(map[string]any{"account": account})
	default: // transfer
		return mustJSON(map[string]any{
			"from":   fmt.Sprintf("acct-%05d", rng.intn(2000)),
			"to":     fmt.Sprintf("acct-%05d", rng.intn(2000)),
			"amount": int64(1 + rng.intn(5000)),
		})
	}
}

// writeAnomaly emits one of several malformed/invalid shapes and returns
// the stable kind label used by the injection manifest.
func writeAnomaly(w *bufio.Writer, rng *lcg, seq int64) string {
	switch rng.intn(7) {
	case 0:
		// Malformed JSON, not a valid record at all.
		_, _ = w.WriteString(`{"seq":` + fmt.Sprintf("%d", seq) + `,"op":"create", BROKEN` + "\n")
		return "MALFORMED_JSON"
	case 1:
		// Blank line: skipped content is still a locatable anomaly.
		_, _ = w.WriteString("\n")
		return "EMPTY_LINE"
	case 2:
		writeJSONLine(w, lineSchema{Seq: 0, Timestamp: baseTimestampMs + seq,
			Actor: "actor-x", Op: "query", OpID: "bad", Payload: mustJSON(map[string]any{"account": "a"})})
		return "MISSING_SEQ"
	case 3:
		writeJSONLine(w, lineSchema{Seq: seq, Timestamp: 0,
			Actor: "actor-x", Op: "query", OpID: "bad", Payload: mustJSON(map[string]any{"account": "a"})})
		return "MISSING_TS"
	case 4:
		writeJSONLine(w, lineSchema{Seq: seq, Timestamp: baseTimestampMs + seq,
			Actor: "", Op: "query", OpID: "bad", Payload: mustJSON(map[string]any{"account": "a"})})
		return "MISSING_ACTOR"
	case 5:
		writeJSONLine(w, lineSchema{Seq: seq, Timestamp: baseTimestampMs + seq,
			Actor: "actor-x", Op: "frobnicate", OpID: "bad", Payload: mustJSON(map[string]any{})})
		return "UNKNOWN_OP"
	default:
		// Out-of-order seq reuses the previous sequence number.
		writeJSONLine(w, lineSchema{Seq: seq - 1, Timestamp: baseTimestampMs + seq,
			Actor: "actor-x", Op: "query", OpID: "bad", Payload: mustJSON(map[string]any{"account": "a"})})
		return "SEQ_OUT_OF_ORDER"
	}
}

func writeJSONLine(w *bufio.Writer, rec lineSchema) {
	encoded, err := json.Marshal(rec)
	if err != nil {
		fatalf("marshal: %v", err)
	}
	_, _ = w.Write(encoded)
	_ = w.WriteByte('\n')
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		fatalf("marshal payload: %v", err)
	}
	return b
}

func writeManifest(path string, injected []injection) {
	f, err := os.Create(path)
	if err != nil {
		fatalf("create manifest: %v", err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, item := range injected {
		if err := enc.Encode(item); err != nil {
			fatalf("write manifest: %v", err)
		}
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "genlog: "+format+"\n", args...)
	os.Exit(1)
}
