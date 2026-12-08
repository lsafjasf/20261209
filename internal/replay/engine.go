package replay

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

const (
	// ModeSequential processes records one at a time in source order.
	ModeSequential = "sequential"
	// ModeParallel fans records out across shard-affine workers and
	// re-orders results back to source order before any output.
	ModeParallel = "parallel"

	schemaVersion = 1
)

// handleFn is the per-record business function. It is a variable so
// tests can inject a panicking handler deterministically; production
// always uses the pure Handle function.
var handleFn = Handle

// Config controls a replay run. MaxInFlight bounds the number of records
// being processed simultaneously, which keeps peak memory flat
// regardless of input size.
type Config struct {
	Mode        string
	ShardCount  int
	MaxInFlight int
}

// Engine runs one replay. Outputs are two deterministic JSONL streams
// plus a Summary. Nothing here reads the wall clock, environment, host
// identity or working directory.
type Engine struct {
	cfg           Config
	resultWriter  *hashingWriter
	anomalyWriter *hashingWriter

	totalLines      int64
	replayedRecords int64
	statusCounts    map[string]int64
	opCounts        map[string]int64
	anomalyCodes    map[string]int64

	lastSeq      int64
	peakInFlight int
}

// NewEngine builds an engine for the given output sinks.
func NewEngine(cfg Config, resultOut, anomalyOut io.Writer) *Engine {
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = 1
	}
	if cfg.MaxInFlight <= 0 {
		cfg.MaxInFlight = 4096
	}
	return &Engine{
		cfg:           cfg,
		resultWriter:  newHashingWriter(resultOut),
		anomalyWriter: newHashingWriter(anomalyOut),
		statusCounts:  map[string]int64{},
		opCounts:      map[string]int64{},
		anomalyCodes:  map[string]int64{},
	}
}

// Run consumes the full stream and returns the deterministic summary.
func (e *Engine) Run(reader *StreamReader) (*Summary, error) {
	var err error
	if e.cfg.Mode == ModeParallel && e.cfg.ShardCount > 1 {
		err = e.runParallel(reader)
	} else {
		err = e.runSequential(reader)
	}
	if err != nil {
		return nil, err
	}
	return e.buildSummary(), nil
}

// PeakInFlight reports the maximum number of records concurrently in
// worker hands during the last run (0 for sequential execution). It is
// operational telemetry and intentionally excluded from the Summary so
// that scheduling differences cannot make summaries diverge.
func (e *Engine) PeakInFlight() int { return e.peakInFlight }

func (e *Engine) runSequential(reader *StreamReader) error {
	for {
		event, err := reader.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if event.Anomaly != nil {
			e.emitAnomaly(event.Anomaly)
			continue
		}
		e.checkSeqAndEmit(e.processRecord(event.Record))
	}
}

// processed bundles a worker outcome with its source line number, which
// is the key used by the re-order buffer.
type processed struct {
	lineNo  int64
	outcome *Outcome
	anomaly *Anomaly
}

func (e *Engine) runParallel(reader *StreamReader) error {
	shards := e.cfg.ShardCount
	queues := make([]chan *Record, shards)
	for i := range queues {
		// Per-shard depth plus the global in-flight semaphore bound
		// total buffered data to MaxInFlight + shard*queueDepth.
		queues[i] = make(chan *Record, 256)
	}
	results := make(chan *processed, e.cfg.MaxInFlight)
	// Bounded semaphore: total records handed to workers never exceeds
	// MaxInFlight, so peak memory is independent of input length.
	semaphore := make(chan struct{}, e.cfg.MaxInFlight)
	var inFlight atomic.Int64
	var peakInFlight atomic.Int64

	var workers sync.WaitGroup
	for i := 0; i < shards; i++ {
		workers.Add(1)
		go func(queue <-chan *Record) {
			defer workers.Done()
			for rec := range queue {
				cur := inFlight.Add(1)
				peakInFlight.Store(max(peakInFlight.Load(), cur))
				item := e.processRecordSafe(rec)
				<-semaphore
				inFlight.Add(-1)
				results <- item
			}
		}(queues[i])
	}

	var readErr error

	// Feeder runs on the calling goroutine, so inFlight/peak tracking and
	// stream reading have no data races. Read anomalies are injected
	// directly into the result stream at their physical line position.
	feeder := func() error {
		for {
			event, err := reader.Next()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if event.Anomaly != nil {
				results <- &processed{lineNo: event.Anomaly.LineNo, anomaly: event.Anomaly}
				continue
			}
			rec := event.Record
			semaphore <- struct{}{}
			queues[ShardFor(rec.Actor, shards)] <- rec
		}
	}

	// Collector owns all output and counters, guaranteeing source-order
	// emission regardless of worker completion order.
	pending := make(map[int64]*processed)
	var nextLine int64 = 1
	collectorDone := make(chan struct{})
	go func() {
		defer close(collectorDone)
		for item := range results {
			pending[item.lineNo] = item
			for {
				next, ok := pending[nextLine]
				if !ok {
					break
				}
				delete(pending, nextLine)
				nextLine++
				e.checkSeqAndEmit(next)
			}
		}
	}()

	readErr = feeder()
	for _, q := range queues {
		close(q)
	}
	workers.Wait()
	close(results)
	<-collectorDone
	e.peakInFlight = int(peakInFlight.Load())

	if len(pending) != 0 {
		return fmt.Errorf("internal error: %d lines lost in reorder buffer", len(pending))
	}
	return readErr
}

// processRecord runs validation and handling with panic recovery.
// Sequence-order checking is deliberately performed later by the
// single-threaded collector in source order, so it cannot race.
func (e *Engine) processRecord(rec *Record) *processed {
	return e.processRecordSafe(rec)
}

func (e *Engine) processRecordSafe(rec *Record) (item *processed) {
	defer func() {
		if r := recover(); r != nil {
			item = &processed{
				lineNo: rec.LineNo,
				anomaly: &Anomaly{
					LineNo:     rec.LineNo,
					ByteOffset: rec.ByteOffset,
					Seq:        seqPtr(rec),
					OpID:       rec.OpID,
					Stage:      StageHandle,
					Code:       ErrHandlerPanic,
					// Only the stable type/value text is kept; runtime
					// stack traces are environment-specific and excluded.
					Message: "handler panic: " + stablePanicText(r),
				},
			}
		}
	}()

	if err := Validate(rec); err != nil {
		pe := err.(*ProcessingError)
		return &processed{lineNo: rec.LineNo, anomaly: &Anomaly{
			LineNo:     rec.LineNo,
			ByteOffset: rec.ByteOffset,
			Seq:        seqPtr(rec),
			OpID:       rec.OpID,
			Stage:      StageValidate,
			Code:       pe.Code,
			Message:    pe.Message,
		}}
	}

	outcome := handleFn(rec)
	return &processed{lineNo: rec.LineNo, outcome: &outcome}
}

// checkSeqAndEmit runs in the collector goroutine, exactly in source
// line order, making the monotonic-seq decision deterministic.
func (e *Engine) checkSeqAndEmit(item *processed) {
	if item.outcome != nil && item.outcome.Status == StatusOK {
		rec := item.outcome.Record
		if rec.Seq <= e.lastSeq {
			item = &processed{lineNo: rec.LineNo, anomaly: &Anomaly{
				LineNo:     rec.LineNo,
				ByteOffset: rec.ByteOffset,
				Seq:        seqPtr(rec),
				OpID:       rec.OpID,
				Stage:      StageValidate,
				Code:       ErrSeqOutOfOrder,
				Message:    fmt.Sprintf("seq %d is not greater than previous seq %d", rec.Seq, e.lastSeq),
			}}
		}
	}
	e.emitProcessed(item)
}

// emitProcessed routes one finalized item to the correct output stream.
func (e *Engine) emitProcessed(item *processed) {
	if item.anomaly != nil {
		e.emitAnomaly(item.anomaly)
		return
	}
	e.emitOutcome(item.outcome)
}

func (e *Engine) emitOutcome(outcome *Outcome) {
	rec := outcome.Record
	e.totalLines++
	e.replayedRecords++
	e.lastSeq = rec.Seq
	e.statusCounts[string(outcome.Status)]++
	e.opCounts[rec.Op]++

	_ = e.resultWriter.WriteLine(resultLine{
		LineNo:     rec.LineNo,
		ByteOffset: rec.ByteOffset,
		Seq:        rec.Seq,
		Timestamp:  rec.Timestamp,
		Actor:      rec.Actor,
		Op:         rec.Op,
		OpID:       rec.OpID,
		Status:     string(outcome.Status),
		Code:       outcome.Code,
		Detail:     outcome.Detail,
		Value:      outcome.Value,
	})
	if outcome.Status != StatusOK {
		e.anomalyCodes[outcome.Code]++
		_ = e.anomalyWriter.WriteLine(anomalyLine{
			LineNo:     rec.LineNo,
			ByteOffset: rec.ByteOffset,
			Seq:        seqPtr(rec),
			OpID:       rec.OpID,
			Stage:      string(StageHandle),
			Code:       outcome.Code,
			Message:    outcome.Detail,
		})
	}
}

func (e *Engine) emitAnomaly(a *Anomaly) {
	e.totalLines++
	e.anomalyCodes[a.Code]++
	_ = e.anomalyWriter.WriteLine(anomalyLine{
		LineNo:     a.LineNo,
		ByteOffset: a.ByteOffset,
		Seq:        a.Seq,
		OpID:       a.OpID,
		Stage:      string(a.Stage),
		Code:       a.Code,
		Message:    a.Message,
		RawSnippet: a.RawSnippet,
	})
}

func (e *Engine) buildSummary() *Summary {
	return &Summary{
		SchemaVersion:     schemaVersion,
		TotalLines:        e.totalLines,
		ReplayedRecords:   e.replayedRecords,
		AnomalyRecords:    countTotal(e.anomalyCodes),
		StatusCounts:      sortedCounts(e.statusCounts),
		OpCounts:          sortedCounts(e.opCounts),
		AnomalyCodeCounts: sortedCounts(e.anomalyCodes),
		ResultHash:        e.resultWriter.Sum(),
		AnomalyHash:       e.anomalyWriter.Sum(),
	}
}

func countTotal(m map[string]int64) int64 {
	var total int64
	for _, v := range m {
		total += v
	}
	return total
}

func seqPtr(rec *Record) *int64 {
	if rec.Seq == 0 {
		return nil
	}
	seq := rec.Seq
	return &seq
}

func stablePanicText(r any) string {
	switch v := r.(type) {
	case error:
		return v.Error()
	case string:
		return v
	default:
		return fmt.Sprintf("%T", r)
	}
}
