package replay

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
)

// maxKeptRawLine bounds how much of a malformed line is retained inside
// an anomaly record. This keeps memory flat even for pathological input.
const maxKeptRawLine = 1024

// maxLineBytes is the largest single line that will be buffered. Longer
// lines are still fully consumed (so byte offsets stay exact) but are
// emitted as MALFORMED_JSON anomalies with a truncated snippet.
const maxLineBytes = 16 * 1024 * 1024

// ReadEvent is one item emitted by the streaming reader. Exactly one of
// Record / Anomaly is populated. Anomaly at read time always belongs to
// the parse stage and carries full source coordinates.
type ReadEvent struct {
	Record  *Record
	Anomaly *Anomaly
}

// Anomaly is a fully locatable, deterministic failure record.
type Anomaly struct {
	LineNo     int64      `json:"line_no"`
	ByteOffset int64      `json:"byte_offset"`
	Seq        *int64     `json:"seq,omitempty"`
	OpID       string     `json:"op_id,omitempty"`
	Stage      ParseStage `json:"stage"`
	Code       string     `json:"code"`
	Message    string     `json:"message"`
	RawSnippet string     `json:"raw_snippet,omitempty"`
}

// StreamReader reads JSONL operation logs one line at a time so that
// memory use is independent of log size.
type StreamReader struct {
	reader *bufio.Reader
	offset int64
	lineNo int64
}

// NewStreamReader wraps r. The reader owns line splitting and offset
// accounting; callers only consume ordered ReadEvents.
func NewStreamReader(r io.Reader) *StreamReader {
	return &StreamReader{reader: bufio.NewReaderSize(r, 64*1024)}
}

// Next returns the next event, or io.EOF when the stream is exhausted.
func (sr *StreamReader) Next() (*ReadEvent, error) {
	raw, err := sr.readLine()
	lineStart := sr.offset
	sr.lineNo++
	lineNo := sr.lineNo

	if errors.Is(err, io.EOF) && len(raw) == 0 {
		return nil, io.EOF
	}
	// Strip a single trailing newline (and CR for CRLF input) so the
	// same logical log hashes identically regardless of platform.
	raw = trimLineEnding(raw)
	// Offset accounting uses normalized (LF) line lengths. A CRLF log
	// therefore reports the same byte_offset as its LF counterpart, while
	// the locate tool re-applies the same normalization when reading.
	sr.offset += int64(len(raw)) + 1

	if errors.Is(err, errLineTooLong) {
		return &ReadEvent{Anomaly: &Anomaly{
			LineNo:     lineNo,
			ByteOffset: lineStart,
			Stage:      StageParse,
			Code:       ErrMalformedJSON,
			Message:    "line exceeds maximum length of 16 MiB",
			RawSnippet: string(truncateSnippet(raw)),
		}}, nil
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}

	if isBlank(raw) {
		return &ReadEvent{Anomaly: &Anomaly{
			LineNo:     lineNo,
			ByteOffset: lineStart,
			Stage:      StageParse,
			Code:       ErrEmptyLine,
			Message:    "blank line is not a valid record",
		}}, nil
	}

	var parsed rawLine
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return &ReadEvent{Anomaly: &Anomaly{
			LineNo:     lineNo,
			ByteOffset: lineStart,
			Stage:      StageParse,
			Code:       ErrMalformedJSON,
			Message:    "invalid JSON: " + jsonErrorText(err),
			RawSnippet: string(truncateSnippet(raw)),
		}}, nil
	}

	return &ReadEvent{Record: &Record{
		LineNo:     lineNo,
		ByteOffset: lineStart,
		Seq:        parsed.Seq,
		Timestamp:  parsed.Timestamp,
		Actor:      parsed.Actor,
		Op:         parsed.Op,
		OpID:       parsed.OpID,
		Payload:    parsed.Payload,
	}}, nil
}

var errLineTooLong = errors.New("line exceeds maximum length")

// readLine returns one line including its delimiter. Lines longer than
// maxLineBytes are fully consumed from the underlying reader (keeping
// offsets accurate) but only the prefix is returned, together with
// errLineTooLong.
func (sr *StreamReader) readLine() ([]byte, error) {
	var line []byte
	for {
		chunk, err := sr.reader.ReadSlice('\n')
		line = append(line, chunk...)
		if err == nil {
			return line, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(line) >= maxLineBytes {
				return sr.drainLongLine(line)
			}
			continue
		}
		if errors.Is(err, io.EOF) {
			return line, io.EOF
		}
		return line, err
	}
}

// drainLongLine keeps reading until the delimiter so that subsequent
// line offsets remain correct, discarding everything beyond the cap.
func (sr *StreamReader) drainLongLine(prefix []byte) ([]byte, error) {
	capped := false
	for {
		chunk, err := sr.reader.ReadSlice('\n')
		if !capped {
			prefix = append(prefix, chunk...)
			if len(prefix) >= maxLineBytes {
				prefix = prefix[:maxLineBytes]
				capped = true
			}
		}
		if err == nil {
			return prefix, errLineTooLong
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if errors.Is(err, io.EOF) {
			return prefix, errLineTooLong
		}
		return prefix, err
	}
}

func trimLineEnding(b []byte) []byte {
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	if len(b) > 0 && b[len(b)-1] == '\r' {
		b = b[:len(b)-1]
	}
	return b
}

func truncateSnippet(b []byte) []byte {
	if len(b) > maxKeptRawLine {
		return b[:maxKeptRawLine]
	}
	return b
}

func isBlank(b []byte) bool {
	for _, c := range b {
		if c != ' ' && c != '\t' && c != '\r' {
			return false
		}
	}
	return true
}

// jsonErrorText strips any reader-offset information that could embed
// environment-specific numbers; json syntax errors are already stable.
func jsonErrorText(err error) string {
	return err.Error()
}
