package replay

import "encoding/json"

// Record is the parsed representation of one operation-log line.
//
// LineNo is the 1-based physical line number in the source file and
// ByteOffset is the 0-based byte offset at which the line starts.
// Both are derived purely from the input stream, so they are identical
// across machines, dates and working directories.
type Record struct {
	LineNo     int64           `json:"line_no"`
	ByteOffset int64           `json:"byte_offset"`
	Seq        int64           `json:"seq"`
	Timestamp  int64           `json:"ts_ms_utc"`
	Actor      string          `json:"actor"`
	Op         string          `json:"op"`
	OpID       string          `json:"op_id"`
	Payload    json.RawMessage `json:"payload"`
}

// rawLine is the on-disk schema of one JSONL record (version 1).
type rawLine struct {
	Seq       int64           `json:"seq"`
	Timestamp int64           `json:"ts_ms"`
	Actor     string          `json:"actor"`
	Op        string          `json:"op"`
	OpID      string          `json:"op_id"`
	Payload   json.RawMessage `json:"payload"`
}

// ParseStage labels where in the pipeline a failure happened.
type ParseStage string

const (
	StageParse    ParseStage = "parse"
	StageValidate ParseStage = "validate"
	StageHandle   ParseStage = "handle"
)

// Status is the deterministic outcome category of a record.
type Status string

const (
	StatusOK       Status = "ok"
	StatusAnomaly  Status = "anomaly"
	StatusRejected Status = "rejected"
	StatusPanic    Status = "panic"
)

// Deterministic error codes. They never contain host-, time- or
// path-specific text, so the same input always yields the same code.
const (
	ErrMalformedJSON  = "MALFORMED_JSON"
	ErrEmptyLine      = "EMPTY_LINE"
	ErrMissingSeq     = "MISSING_SEQ"
	ErrSeqOutOfOrder  = "SEQ_OUT_OF_ORDER"
	ErrMissingTS      = "MISSING_TS"
	ErrMissingActor   = "MISSING_ACTOR"
	ErrMissingOp      = "MISSING_OP"
	ErrUnknownOp      = "UNKNOWN_OP"
	ErrInvalidPayload = "INVALID_PAYLOAD"
	ErrHandlerPanic   = "HANDLER_PANIC"
)
