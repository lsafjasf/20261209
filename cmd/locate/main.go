package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
)

// locatable is the subset of the anomaly ledger used for verification.
type locatable struct {
	LineNo     int64  `json:"line_no"`
	ByteOffset int64  `json:"byte_offset"`
	Stage      string `json:"stage"`
	Code       string `json:"code"`
	RawSnippet string `json:"raw_snippet,omitempty"`
}

type verifyReport struct {
	Checked       int64  `json:"checked"`
	AllLocated    bool   `json:"all_located"`
	Mismatched    int64  `json:"mismatched"`
	FirstMismatch string `json:"first_mismatch,omitempty"`
	SourceSize    int64  `json:"source_size_bytes"`
}

func main() {
	input := flag.String("input", "", "original JSONL operation log")
	ledger := flag.String("ledger", "", "anomaly ledger JSONL produced by replay")
	flag.Parse()
	if *input == "" || *ledger == "" {
		fatalf("both -input and -ledger are required")
	}

	byOffset, report, err := loadLedger(*ledger)
	if err != nil {
		fatalf("%v", err)
	}

	sourceSize, mismatched, firstMismatch, err := scanSource(*input, byOffset)
	if err != nil {
		fatalf("%v", err)
	}
	report.SourceSize = sourceSize
	report.Mismatched = mismatched
	report.FirstMismatch = firstMismatch
	report.AllLocated = mismatched == 0

	encoded, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(encoded))
	if !report.AllLocated {
		os.Exit(2)
	}
}

// loadLedger indexes every anomaly by its normalized byte offset. Memory
// scales with anomaly count, never with source size.
func loadLedger(path string) (map[int64]locatable, verifyReport, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, verifyReport{}, fmt.Errorf("open ledger: %w", err)
	}
	defer f.Close()

	byOffset := make(map[int64]locatable)
	report := verifyReport{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 32*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var entry locatable
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, verifyReport{}, fmt.Errorf("malformed ledger line: %w", err)
		}
		report.Checked++
		byOffset[entry.ByteOffset] = entry
	}
	return byOffset, report, scanner.Err()
}

// scanSource walks the source once. logicalPos is the normalized offset
// (CRLF collapsed to LF, matching the replay reader); physicalLine counts
// real lines. Each ledger entry is validated at its declared offset.
func scanSource(path string, byOffset map[int64]locatable) (int64, int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, "", fmt.Errorf("open source: %w", err)
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 128*1024)

	var logicalPos, physicalLine, sourceSize, mismatched int64
	var firstMismatch string
	recordMismatch := func(format string, args ...any) {
		mismatched++
		if firstMismatch == "" {
			firstMismatch = fmt.Sprintf(format, args...)
		}
	}

	for {
		raw, readErr := readFullLine(reader)
		if len(raw) > 0 || !errors.Is(readErr, io.EOF) {
			lineStart := logicalPos
			physicalLine++
			// raw keeps the trailing LF; normalize for offset math and
			// snippet comparison exactly as the replay reader does.
			line := trimCR(bytes.TrimSuffix(raw, []byte("\n")))
			logicalPos += int64(len(line)) + 1
			sourceSize += int64(len(raw))

			if entry, ok := byOffset[lineStart]; ok {
				delete(byOffset, lineStart)
				if entry.LineNo != physicalLine {
					recordMismatch("offset=%d ledger line_no=%d actual line=%d",
						lineStart, entry.LineNo, physicalLine)
				}
				if entry.RawSnippet != "" && !bytes.HasPrefix(line, []byte(entry.RawSnippet)) {
					recordMismatch("line_no=%d snippet does not match source bytes", entry.LineNo)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return 0, 0, "", fmt.Errorf("scan source: %w", readErr)
		}
	}

	if len(byOffset) > 0 {
		remaining := make([]int64, 0, len(byOffset))
		for off := range byOffset {
			remaining = append(remaining, off)
		}
		sort.Slice(remaining, func(i, j int) bool { return remaining[i] < remaining[j] })
		for _, off := range remaining {
			recordMismatch("line_no=%d offset=%d is not a line boundary in source",
				byOffset[off].LineNo, off)
		}
	}
	return sourceSize, mismatched, firstMismatch, nil
}

// readFullLine returns one line including its trailing LF, transparently
// growing the buffer across bufio.ErrBufferFull so long lines keep their
// offsets correct.
func readFullLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		line = append(line, chunk...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			return line, io.EOF
		}
		return line, err
	}
}

func trimCR(b []byte) []byte {
	if len(b) > 0 && b[len(b)-1] == '\r' {
		return b[:len(b)-1]
	}
	return b
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "locate: "+format+"\n", args...)
	os.Exit(1)
}
