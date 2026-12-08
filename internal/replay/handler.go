package replay

import (
	"encoding/json"
	"fmt"
)

// Known operation names. They are the closed set the replay engine
// understands; anything else is a deterministic UNKNOWN_OP rejection.
const (
	OpCreate   = "create"
	OpUpdate   = "update"
	OpDelete   = "delete"
	OpQuery    = "query"
	OpTransfer = "transfer"
)

// Payload schemas for the five operations. All numeric fields are
// integers: no floating point is used anywhere, eliminating a whole
// class of cross-platform formatting differences.
type createPayload struct {
	Account string `json:"account"`
	Balance int64  `json:"balance"`
}

type updatePayload struct {
	Account string `json:"account"`
	Delta   int64  `json:"delta"`
}

type deletePayload struct {
	Account string `json:"account"`
}

type queryPayload struct {
	Account string `json:"account"`
}

type transferPayload struct {
	From   string `json:"from"`
	To     string `json:"to"`
	Amount int64  `json:"amount"`
}

// Outcome is the deterministic result of applying one record. Every
// field is derived solely from the input record.
type Outcome struct {
	Record *Record
	Status Status
	Code   string
	Detail string
	Value  int64
}

// ProcessingError marks a deterministic handler failure. It carries a
// stable error code rather than a runtime-generated message.
type ProcessingError struct {
	Code    string
	Message string
}

func (e *ProcessingError) Error() string { return e.Code + ": " + e.Message }

// Validate performs schema-level checks independent of handler logic.
func Validate(rec *Record) error {
	if rec.Seq <= 0 {
		return &ProcessingError{Code: ErrMissingSeq, Message: "seq must be a positive integer"}
	}
	if rec.Timestamp <= 0 {
		return &ProcessingError{Code: ErrMissingTS, Message: "ts_ms must be a positive epoch millisecond"}
	}
	if rec.Actor == "" {
		return &ProcessingError{Code: ErrMissingActor, Message: "actor must be non-empty"}
	}
	if rec.Op == "" {
		return &ProcessingError{Code: ErrMissingOp, Message: "op must be non-empty"}
	}
	return nil
}

// Handle applies one record. It is a pure function of the record: no
// wall clock, randomness, host identity or mutable global state.
func Handle(rec *Record) Outcome {
	switch rec.Op {
	case OpCreate:
		return handleCreate(rec)
	case OpUpdate:
		return handleUpdate(rec)
	case OpDelete:
		return handleDelete(rec)
	case OpQuery:
		return handleQuery(rec)
	case OpTransfer:
		return handleTransfer(rec)
	default:
		return Outcome{Record: rec, Status: StatusRejected, Code: ErrUnknownOp,
			Detail: fmt.Sprintf("op %q is not supported", rec.Op)}
	}
}

func handleCreate(rec *Record) Outcome {
	var p createPayload
	if err := decodePayload(rec.Payload, &p); err != nil {
		return reject(rec, err)
	}
	if p.Account == "" {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "create.account is required"})
	}
	if p.Balance < 0 {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "create.balance must be non-negative"})
	}
	return Outcome{Record: rec, Status: StatusOK, Value: p.Balance,
		Detail: "created " + p.Account}
}

func handleUpdate(rec *Record) Outcome {
	var p updatePayload
	if err := decodePayload(rec.Payload, &p); err != nil {
		return reject(rec, err)
	}
	if p.Account == "" {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "update.account is required"})
	}
	return Outcome{Record: rec, Status: StatusOK, Value: p.Delta,
		Detail: "updated " + p.Account}
}

func handleDelete(rec *Record) Outcome {
	var p deletePayload
	if err := decodePayload(rec.Payload, &p); err != nil {
		return reject(rec, err)
	}
	if p.Account == "" {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "delete.account is required"})
	}
	return Outcome{Record: rec, Status: StatusOK, Detail: "deleted " + p.Account}
}

func handleQuery(rec *Record) Outcome {
	var p queryPayload
	if err := decodePayload(rec.Payload, &p); err != nil {
		return reject(rec, err)
	}
	if p.Account == "" {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "query.account is required"})
	}
	return Outcome{Record: rec, Status: StatusOK, Detail: "queried " + p.Account}
}

func handleTransfer(rec *Record) Outcome {
	var p transferPayload
	if err := decodePayload(rec.Payload, &p); err != nil {
		return reject(rec, err)
	}
	if p.From == "" || p.To == "" {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "transfer.from and transfer.to are required"})
	}
	if p.From == p.To {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "transfer.from and transfer.to must differ"})
	}
	if p.Amount <= 0 {
		return reject(rec, &ProcessingError{Code: ErrInvalidPayload, Message: "transfer.amount must be positive"})
	}
	return Outcome{Record: rec, Status: StatusOK, Value: p.Amount,
		Detail: fmt.Sprintf("transferred %d %s->%s", p.Amount, p.From, p.To)}
}

func decodePayload(raw json.RawMessage, dst any) error {
	if len(raw) == 0 {
		return &ProcessingError{Code: ErrInvalidPayload, Message: "payload is required"}
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return &ProcessingError{Code: ErrInvalidPayload, Message: "payload schema mismatch: " + err.Error()}
	}
	return nil
}

func reject(rec *Record, err error) Outcome {
	pe, ok := err.(*ProcessingError)
	if !ok {
		pe = &ProcessingError{Code: ErrInvalidPayload, Message: err.Error()}
	}
	return Outcome{Record: rec, Status: StatusRejected, Code: pe.Code, Detail: pe.Message}
}
