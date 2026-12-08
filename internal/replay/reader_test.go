package replay

import (
	"io"
	"strings"
	"testing"
)

func drain(t *testing.T, input string) []*ReadEvent {
	t.Helper()
	r := NewStreamReader(strings.NewReader(input))
	var events []*ReadEvent
	for {
		ev, err := r.Next()
		if err == io.EOF {
			return events
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		events = append(events, ev)
	}
}

func TestEmptyInput(t *testing.T) {
	if events := drain(t, ""); len(events) != 0 {
		t.Fatalf("expected no events, got %d", len(events))
	}
}

func TestBlankLineIsAnomalyNotSkipped(t *testing.T) {
	input := validLine(1) + "\n" + validLine(2)
	events := drain(t, input)
	if len(events) != 3 {
		t.Fatalf("expected 3 events (2 records + 1 blank anomaly), got %d", len(events))
	}
	if events[1].Anomaly == nil || events[1].Anomaly.Code != ErrEmptyLine {
		t.Fatal("blank line must be reported as EMPTY_LINE, not skipped")
	}
	if events[1].Anomaly.LineNo != 2 {
		t.Fatalf("blank line must keep physical line number 2, got %d", events[1].Anomaly.LineNo)
	}
	// The record after the blank must retain correct coordinates.
	if events[2].Record.LineNo != 3 || events[2].Record.ByteOffset == 0 {
		t.Fatal("line after blank has wrong coordinates")
	}
}

func TestLongLineKeepsOffsetsCorrect(t *testing.T) {
	// Build a line longer than the reader's buffering threshold but
	// under the hard cap, then follow it with a valid record. The second
	// record's offset must still line up exactly.
	long := strings.Repeat("x", 200*1024) + "\n"
	follow := validLine(2)
	input := long + follow
	events := drain(t, input)
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[0].Anomaly == nil || events[0].Anomaly.Code != ErrMalformedJSON {
		t.Fatal("long non-JSON line must be a malformed anomaly")
	}
	wantOffset := int64(len(long))
	if events[1].Record.ByteOffset != wantOffset {
		t.Fatalf("offset after long line = %d, want %d", events[1].Record.ByteOffset, wantOffset)
	}
	if events[1].Record.LineNo != 2 {
		t.Fatalf("following record line_no = %d, want 2", events[1].Record.LineNo)
	}
}

func TestCRLFOffsetsMatchLF(t *testing.T) {
	lf := drain(t, validLine(1)+validLine(2))
	crlf := drain(t, strings.ReplaceAll(validLine(1)+validLine(2), "\n", "\r\n"))
	if len(lf) != len(crlf) {
		t.Fatalf("event count differs: %d vs %d", len(lf), len(crlf))
	}
	for i := range lf {
		lfOff := coordinateOf(lf[i])
		crOff := coordinateOf(crlf[i])
		if lfOff != crOff {
			t.Fatalf("event %d offset differs: lf=%d crlf=%d", i, lfOff, crOff)
		}
	}
}

func coordinateOf(ev *ReadEvent) int64 {
	if ev.Record != nil {
		return ev.Record.ByteOffset
	}
	return ev.Anomaly.ByteOffset
}
