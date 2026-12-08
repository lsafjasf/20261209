package server_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"reliable-dispatch/internal/outbox"
	"reliable-dispatch/internal/server"
	"reliable-dispatch/internal/store"
)

func newTestServer(t *testing.T, maxBacklog int64) *server.Server {
	t.Helper()
	db, err := store.Open(filepath.Join(t.TempDir(), "outbox.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ob, err := outbox.New(db)
	if err != nil {
		t.Fatal(err)
	}
	return &server.Server{Outbox: ob, MaxBacklog: maxBacklog}
}

func submit(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/messages", strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestBackpressureBoundsBacklog: once the backlog cap is hit, further
// submissions are rejected with 429 instead of growing without bound.
func TestBackpressureBoundsBacklog(t *testing.T) {
	srv := newTestServer(t, 100)
	h := srv.Handler()
	accepted, rejected := 0, 0
	for i := 0; i < 150; i++ {
		rec := submit(t, h, fmt.Sprintf(`{"payload":{"i":%d}}`, i))
		switch rec.Code {
		case http.StatusAccepted:
			accepted++
		case http.StatusTooManyRequests:
			rejected++
		default:
			t.Fatalf("unexpected status %d", rec.Code)
		}
	}
	if accepted != 100 || rejected != 50 {
		t.Fatalf("accepted=%d rejected=%d, want 100/50", accepted, rejected)
	}
	// After the relay drains some messages (simulated via the gauge
	// callback), submissions are accepted again.
	srv.NotePublished(50)
	if rec := submit(t, h, `{"payload":{"i":999}}`); rec.Code != http.StatusAccepted {
		t.Fatalf("after drain got %d, want 202", rec.Code)
	}
}

// TestSubmitReturnsID: a successful submit returns the message id the
// client can use for idempotent retries.
func TestSubmitReturnsID(t *testing.T) {
	srv := newTestServer(t, 0)
	h := srv.Handler()
	rec := submit(t, h, `{"payload":{"a":1}}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("got %d", rec.Code)
	}
	var resp struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || resp.ID == "" {
		t.Fatalf("bad response: %v %q", err, rec.Body.String())
	}
	// Client-supplied id is echoed back (idempotent retry contract).
	rec = submit(t, h, `{"id":"client-1","payload":{"a":2}}`)
	if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), "client-1") {
		t.Fatalf("got %d %q", rec.Code, rec.Body.String())
	}
}
