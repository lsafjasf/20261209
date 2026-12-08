package replay

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
	"io"
	"sort"
)

// Summary is the deterministic replay report. It contains only values
// derived from the input stream: no wall-clock time, host name, path,
// goroutine id or runtime version. Two replays of the same log on any
// machine or date produce byte-identical summaries.
type Summary struct {
	SchemaVersion     int          `json:"schema_version"`
	TotalLines        int64        `json:"total_lines"`
	ReplayedRecords   int64        `json:"replayed_records"`
	AnomalyRecords    int64        `json:"anomaly_records"`
	StatusCounts      []NamedCount `json:"status_counts"`
	OpCounts          []NamedCount `json:"op_counts"`
	AnomalyCodeCounts []NamedCount `json:"anomaly_code_counts"`
	ResultHash        string       `json:"result_sha256"`
	AnomalyHash       string       `json:"anomaly_sha256"`
}

// NamedCount is a stable key/value pair. Slices of NamedCount are always
// sorted by Name before serialization, replacing nondeterministic maps.
type NamedCount struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

// resultLine and anomalyLine define the canonical, fixed-field JSONL
// schemas of the two output streams.
type resultLine struct {
	LineNo     int64  `json:"line_no"`
	ByteOffset int64  `json:"byte_offset"`
	Seq        int64  `json:"seq"`
	Timestamp  int64  `json:"ts_ms_utc"`
	Actor      string `json:"actor"`
	Op         string `json:"op"`
	OpID       string `json:"op_id"`
	Status     string `json:"status"`
	Code       string `json:"code,omitempty"`
	Detail     string `json:"detail,omitempty"`
	Value      int64  `json:"value"`
}

type anomalyLine struct {
	LineNo     int64  `json:"line_no"`
	ByteOffset int64  `json:"byte_offset"`
	Seq        *int64 `json:"seq,omitempty"`
	OpID       string `json:"op_id,omitempty"`
	Stage      string `json:"stage"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	RawSnippet string `json:"raw_snippet,omitempty"`
}

// hashingWriter tees every canonical line into a SHA-256 stream while
// forwarding it to the real output.
type hashingWriter struct {
	out  io.Writer
	hash hash.Hash
}

func newHashingWriter(out io.Writer) *hashingWriter {
	return &hashingWriter{out: out, hash: sha256.New()}
}

func (w *hashingWriter) WriteLine(v any) error {
	encoded, err := json.Marshal(v)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if _, err := w.hash.Write(encoded); err != nil {
		return err
	}
	_, err = w.out.Write(encoded)
	return err
}

func (w *hashingWriter) Sum() string {
	return hex.EncodeToString(w.hash.Sum(nil))
}

func sortedCounts(m map[string]int64) []NamedCount {
	out := make([]NamedCount, 0, len(m))
	for name, count := range m {
		out = append(out, NamedCount{Name: name, Count: count})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// WriteSummary serializes the summary with a stable field order.
func WriteSummary(w io.Writer, s *Summary) error {
	encoded, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	_, err = w.Write(append(encoded, '\n'))
	return err
}
